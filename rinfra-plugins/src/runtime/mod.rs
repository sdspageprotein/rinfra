use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "http-server")]
use axum::Router;
use rinfra_core::appstate::AppState;
#[cfg(feature = "cluster")]
use rinfra_core::cluster::{
    ClusterBackend, ClusterBackendReporter, Endpoint, NodeRegistry, NodeStatusWriter,
};
#[cfg(feature = "cluster")]
use rinfra_core::config::ClusterPluginConfigs;
#[cfg(any(feature = "http-server", feature = "tcp-server", feature = "grpc"))]
use rinfra_core::config::ListenerConfig;
use rinfra_core::config::{ListenerProtocol, RinfraConfig};
use rinfra_core::error::{AppError, ErrorCode};
#[cfg(feature = "tcp-server")]
use rinfra_core::net::tcp::TcpHandler;
#[cfg(feature = "tcp-server")]
use rinfra_core::net::transform::{ByteTransform, CompressorTransform, TransformRegistry};
#[cfg(feature = "http-server")]
use rinfra_core::net::ws::WsHandler;
use rinfra_core::plugin::{Plugin, PluginContext, PluginRegistry};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
#[cfg(feature = "grpc")]
use tonic::transport::server::Router as TonicRouter;
use tracing::{error, info, warn};

#[cfg(feature = "cluster-etcd")]
use crate::cluster::EtcdRegistry;
#[cfg(feature = "cluster")]
use crate::cluster::{CachedNodeList, ClusterConnection, ClusterServer, ConnectedRegistry};
use crate::config as config_loader;
use crate::infrastructure::Resources;
use rinfra_core::DbConnection;
#[cfg(feature = "logging")]
use crate::log::init_observability;
#[cfg(feature = "http-server")]
use crate::net::middleware::builtin_http_middlewares;
#[cfg(feature = "http-server")]
use crate::net::{HttpServer, HttpTasks, WsTracker, ws_upgrade_handler};
#[cfg(feature = "tcp-server")]
use crate::net::TcpServer;
use crate::plugin::configured_plugins;
#[cfg(feature = "grpc")]
use crate::rpc::GrpcServer;
#[cfg(feature = "tcp-server")]
use crate::rpc::trpc::handler::TrpcHandler;
use crate::telemetry::{self, OtelGuard};

/// Shared cluster node list, periodically synced from the main node.
/// Available in `AppState` on worker nodes via `state.get::<ClusterNodeList>()`.
///
/// Kept only for source compatibility: it exposes the raw list, so every caller
/// has to re-implement status filtering and risks routing traffic to `Offline`
/// or `Draining` nodes. `state.node_registry()` is now populated on worker nodes
/// too and its `discover()` applies that filtering once, centrally.
#[deprecated(note = "use state.node_registry() instead")]
#[derive(Clone)]
pub struct ClusterNodeList(pub Arc<tokio::sync::RwLock<Vec<rinfra_core::cluster::NodeInfo>>>);

/// Cluster handles produced during setup, published into `AppState` in one place.
///
/// Trait objects rather than concrete registries, because which type fills each
/// slot depends on the backend: the embedded main node contributes
/// [`ConnectedRegistry`], an etcd node contributes `EtcdRegistry`, and an
/// embedded worker contributes only a read-only cache.
#[derive(Default)]
#[cfg(feature = "cluster")]
struct ClusterHandles {
    /// Read side. Present on every cluster-mode node.
    registry: Option<Arc<dyn NodeRegistry>>,
    /// Write side for operator-driven status changes. Absent on embedded
    /// workers, which have no authority over the registry; the admin API reads
    /// that absence as "this process cannot service a status change".
    status_writer: Option<Arc<dyn NodeStatusWriter>>,
    /// Raw list behind the deprecated [`ClusterNodeList`], embedded worker only.
    legacy_cached: Option<CachedNodeList>,
    /// Backend health source. Absent for the embedded backend, which has nothing
    /// to report beyond a static "healthy".
    backend: Option<Arc<dyn ClusterBackendReporter>>,
}

/// Publishes the cluster handles into `AppState`.
///
/// Split out of `run()` so the wiring itself is unit testable: worker nodes used
/// to leave `state.node_registry()` empty, which forced callers to special-case
/// the worker role.
#[cfg(feature = "cluster")]
fn install_cluster_state(state: &mut AppState, handles: ClusterHandles) {
    if let Some(writer) = handles.status_writer {
        state.set::<Arc<dyn NodeStatusWriter>>(writer);
    }

    if let Some(registry) = handles.registry {
        state.set::<Arc<dyn NodeRegistry>>(registry);
    }

    if let Some(backend) = handles.backend {
        state.set::<Arc<dyn ClusterBackendReporter>>(backend);
    }

    if let Some(cached) = handles.legacy_cached {
        #[allow(deprecated)]
        state.set(ClusterNodeList(cached.shared()));
    }
}

/// Resolves `plugins.cluster.backend` into a [`ClusterBackend`], failing on an
/// unknown value or one whose feature is missing from this build.
///
/// Both cases are startup failures rather than a fallback to `embedded`: a node
/// that silently fell back would register where nobody looks while reporting
/// itself healthy.
#[cfg(feature = "cluster")]
fn resolve_backend(config: &ClusterPluginConfigs) -> Result<ClusterBackend, AppError> {
    let backend = ClusterBackend::parse(&config.backend)?;

    #[cfg(not(feature = "cluster-etcd"))]
    if backend == ClusterBackend::Etcd {
        return Err(etcd_feature_missing());
    }

    Ok(backend)
}

/// The `etcd`-without-feature error, carrying the command that fixes it.
#[cfg(not(feature = "cluster-etcd"))]
#[cfg(feature = "cluster")]
fn etcd_feature_missing() -> AppError {
    AppError::new(
        rinfra_core::error::ErrorCode::ClusterBackendUnsupported,
        "cluster backend \"etcd\" requires the 'cluster-etcd' feature; \
         rebuild with --features cluster-etcd",
    )
}

#[cfg(feature = "http-server")]
type RouterLayer = Box<dyn FnOnce(Router) -> Router + Send>;
#[cfg(feature = "http-server")]
type HttpRouterFn = Box<dyn FnOnce(Arc<AppState>) -> Router + Send>;
#[cfg(feature = "grpc")]
type GrpcServiceFn = Box<dyn FnOnce(TonicRouter) -> TonicRouter + Send>;
#[cfg(feature = "tcp-server")]
type TrpcServiceEntry = (
    String,
    Arc<
        dyn Fn(
                Vec<u8>,
            ) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Vec<u8>, AppError>> + Send>,
            > + Send
            + Sync,
    >,
);

pub struct Application {
    // Keep resources alive even when no listener captures AppState.
    state: Option<Arc<AppState>>,
    resources: Resources,
    config: RinfraConfig,
    registry: PluginRegistry,
    servers: JoinSet<Result<(), AppError>>,
    plugins: crate::plugin::SelectedPlugins,
    #[cfg(feature = "http-server")]
    http_routers: HashMap<String, Vec<HttpRouterFn>>,
    #[cfg(feature = "http-server")]
    http_layers: HashMap<String, Vec<RouterLayer>>,
    #[cfg(feature = "http-server")]
    ws_handlers: HashMap<String, Arc<dyn WsHandler>>,
    #[cfg(feature = "tcp-server")]
    tcp_handlers: HashMap<String, Arc<dyn TcpHandler>>,
    #[cfg(feature = "grpc")]
    grpc_services: HashMap<String, Vec<GrpcServiceFn>>,
    #[cfg(feature = "tcp-server")]
    trpc_services: HashMap<String, Vec<TrpcServiceEntry>>,
    #[cfg(feature = "cluster")]
    node_metadata: HashMap<String, String>,
    #[cfg(feature = "cluster")]
    cluster_handles: ClusterHandles,
    /// Kept beyond `AppState` registration because shutdown needs the concrete
    /// type: announcing `Draining` and revoking leases are not part of any
    /// backend-agnostic trait.
    #[cfg(feature = "cluster-etcd")]
    cluster_etcd: Option<Arc<EtcdRegistry>>,
    #[cfg(feature = "tcp-server")]
    transform_registry: TransformRegistry,
    #[cfg(feature = "http-server")]
    extra_http_middlewares: Vec<Arc<dyn rinfra_core::net::middleware::HttpMiddleware>>,
    #[cfg(feature = "tcp-server")]
    extra_tcp_middlewares: Vec<Arc<dyn rinfra_core::net::tcp::TcpMiddleware>>,
    #[cfg(feature = "metrics")]
    metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
    otel_guard: Option<OtelGuard>,
}

// The registry can be used to build routers before a new instance is
// allowed to replace an existing registration or accept connections.
#[cfg(feature = "cluster")]
enum PreparedCluster {
    Standalone,
    Main(Arc<ConnectedRegistry>, TcpListener),
    Worker(ClusterConnection),
    #[cfg(feature = "cluster-etcd")]
    Etcd(Arc<EtcdRegistry>, Option<TcpListener>, Vec<Endpoint>),
}

impl Drop for Application {
    fn drop(&mut self) {
        // A caller may drop run() in select! or abort its task. Async cleanup
        // cannot be awaited here, but synchronous stop hooks still have to run.
        self.registry.stop_accepting();
    }
}

pub struct ApplicationBuilder {
    resources: Resources,
    config_path: Option<String>,
    config: Option<RinfraConfig>,
    extra_plugins: Vec<Box<dyn Plugin>>,
    replacements: Vec<Box<dyn Plugin>>,
    #[cfg(feature = "http-server")]
    http_routers: HashMap<String, Vec<HttpRouterFn>>,
    #[cfg(feature = "http-server")]
    http_layers: HashMap<String, Vec<RouterLayer>>,
    #[cfg(feature = "http-server")]
    ws_handlers: HashMap<String, Arc<dyn WsHandler>>,
    #[cfg(feature = "tcp-server")]
    tcp_handlers: HashMap<String, Arc<dyn TcpHandler>>,
    #[cfg(feature = "grpc")]
    grpc_services: HashMap<String, Vec<GrpcServiceFn>>,
    #[cfg(feature = "tcp-server")]
    trpc_services: HashMap<String, Vec<TrpcServiceEntry>>,
    node_metadata: HashMap<String, String>,
    #[cfg(feature = "tcp-server")]
    extra_transforms: Vec<Arc<dyn ByteTransform>>,
    #[cfg(feature = "http-server")]
    extra_http_middlewares: Vec<Arc<dyn rinfra_core::net::middleware::HttpMiddleware>>,
    #[cfg(feature = "tcp-server")]
    extra_tcp_middlewares: Vec<Arc<dyn rinfra_core::net::tcp::TcpMiddleware>>,
}

impl Application {
    pub fn builder() -> ApplicationBuilder {
        ApplicationBuilder {
            resources: Resources::default(),
            config_path: None,
            config: None,
            extra_plugins: Vec::new(),
            replacements: Vec::new(),
            #[cfg(feature = "http-server")]
            http_routers: HashMap::new(),
            #[cfg(feature = "http-server")]
            http_layers: HashMap::new(),
            #[cfg(feature = "http-server")]
            ws_handlers: HashMap::new(),
            #[cfg(feature = "tcp-server")]
            tcp_handlers: HashMap::new(),
            #[cfg(feature = "grpc")]
            grpc_services: HashMap::new(),
            #[cfg(feature = "tcp-server")]
            trpc_services: HashMap::new(),
            node_metadata: HashMap::new(),
            #[cfg(feature = "tcp-server")]
            extra_transforms: Vec::new(),
            #[cfg(feature = "http-server")]
            extra_http_middlewares: Vec::new(),
            #[cfg(feature = "tcp-server")]
            extra_tcp_middlewares: Vec::new(),
        }
    }

    pub fn config(&self) -> &RinfraConfig {
        &self.config
    }

    pub fn registry(&self) -> &PluginRegistry {
        &self.registry
    }

    async fn build_plugins(&mut self, mut ctx: PluginContext) -> Result<PluginContext, AppError> {
        std::mem::take(&mut self.resources)
            .build(
                &mut self.registry,
                std::mem::take(&mut self.plugins),
                &mut ctx,
            )
            .await?;
        // The core registry can also be used on its own without the default
        // memory plugin. A running application must provide the selected bus.
        if self.config.plugins.mq.backend == rinfra_core::config::MqBackend::Memory
            && ctx.get::<Arc<dyn rinfra_core::MessageBus>>().is_none()
        {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "missing required service mq.memory",
            ));
        }
        Ok(ctx)
    }

    #[cfg(all(
        test,
        feature = "cluster",
        feature = "http-server",
        feature = "tcp-server"
    ))]
    async fn build_with_plugins(&mut self) -> Result<AppState, AppError> {
        let ctx = self
            .build_plugins(PluginContext::new(self.config.clone()))
            .await?;
        self.finish_build(ctx)
    }

    fn finish_build(&mut self, ctx: PluginContext) -> Result<AppState, AppError> {
        #[cfg(feature = "cluster-etcd")]
        let mut ctx = ctx;
        // Registered here rather than by a plugin because the cluster backend is
        // assembled by the runtime. Present only under the etcd backend: the
        // embedded backend has no external dependency that could be unreachable,
        // and a permanently-healthy check item would be noise.
        #[cfg(feature = "cluster-etcd")]
        if let Some(etcd) = &self.cluster_etcd {
            ctx.add_health_checker(Arc::new(crate::health::EtcdHealthChecker::new(
                etcd.clone() as Arc<dyn ClusterBackendReporter>,
            )));
        }

        let (state, routers) = ctx.into_app_parts();

        #[cfg(feature = "http-server")]
        self.bind_plugin_routes(routers)?;
        #[cfg(not(feature = "http-server"))]
        if !routers.is_empty() {
            return Err(AppError::new(
                ErrorCode::ServerStartFailed,
                "plugin routers require http-server",
            ));
        }
        Ok(state)
    }

    #[cfg(feature = "http-server")]
    fn bind_plugin_routes(
        &mut self,
        routers: Vec<Box<dyn std::any::Any + Send>>,
    ) -> Result<(), AppError> {
        let names: Vec<_> = self
            .config
            .plugins
            .net
            .listeners
            .iter()
            .filter(|l| l.protocol == ListenerProtocol::Http)
            .map(|l| &l.name)
            .collect();
        for route in routers {
            let (name, raw) = match route.downcast::<rinfra_core::plugin::ListenerRouter>() {
                Ok(target) => (target.listener, target.router),
                Err(raw) => {
                    let [name] = names.as_slice() else {
                        return Err(AppError::new(
                            ErrorCode::ConfigValidationFailed,
                            "an unqualified plugin router requires exactly one HTTP listener. Use add_router_for",
                        ));
                    };
                    (name.to_string(), raw)
                }
            };
            let router = *raw.downcast::<Router>().map_err(|_| AppError::new(
                ErrorCode::ConfigValidationFailed, format!("expected axum::Router for '{name}'")
            ))?;
            self.http_routers.entry(name).or_default().push(Box::new(move |_| router));
        }
        for name in self
            .http_routers
            .keys()
            .chain(self.http_layers.keys())
            .chain(self.ws_handlers.keys())
        {
            if !names.contains(&name) {
                return Err(AppError::new(
                    ErrorCode::ConfigValidationFailed,
                    format!("unknown HTTP listener '{name}'"),
                ));
            }
        }
        Ok(())
    }

    pub async fn run(self) -> Result<(), AppError> {
        self.run_until(wait_for_shutdown_signal()).await
    }

    /// Run with an application-supplied shutdown signal. Await the returned
    /// future to drain work and run asynchronous cleanup. Dropping it can
    /// only request cancellation through synchronous stop hooks.
    /// A startup or server error takes precedence over a cleanup error.
    pub async fn run_until(mut self, stop: impl Future<Output = ()>) -> Result<(), AppError> {
        let token = CancellationToken::new();
        let _cancel_on_drop = token.clone().drop_guard();
        let shutdown = self.config.runtime.shutdown.clone();
        #[cfg(feature = "http-server")]
        let force_http = CancellationToken::new();
        #[cfg(feature = "http-server")]
        let _force_on_drop = force_http.clone().drop_guard();
        #[cfg(feature = "http-server")]
        let ws = Arc::new(WsTracker::with_force(force_http.clone()));
        #[cfg(feature = "http-server")]
        let http = HttpTasks::new(force_http.clone());
        let result = match self
            .start(
                &token,
                #[cfg(feature = "http-server")]
                &ws,
                #[cfg(feature = "http-server")]
                &http,
            )
            .await
        {
            Err(e) => Err(e),
            Ok(()) => tokio::select! {
                _ = stop => Ok(()),
                exit = self.servers.join_next(), if !self.servers.is_empty() => match exit {
                    Some(Ok(Err(e))) => Err(e),
                    Some(Err(e)) => Err(AppError::new(ErrorCode::ServerStartFailed, format!("server task failed: {e}"))),
                    _ => Err(AppError::new(ErrorCode::ServerStartFailed, "server stopped unexpectedly")),
                },
            },
        };

        // Stop accepting work. Keep plugin resources alive until the servers
        // (including their in-flight requests) finish or the shared deadline expires.
        token.cancel();
        self.registry.stop_accepting();
        let grace = Duration::from_secs(shutdown.grace_period_secs);
        let drain = if result.is_ok() {
            Duration::from_secs(self.config.plugins.cluster.drain_wait_secs)
        } else {
            Duration::ZERO
        };
        let mut servers = std::mem::take(&mut self.servers);
        let wait = async {
            while let Some(outcome) = servers.join_next().await {
                match outcome {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => error!(error = %e, "server shutdown failed"),
                    Err(e) => error!(error = %e, "server task failed during shutdown"),
                }
            }
            // Account for connections even if their listener exited early.
            #[cfg(feature = "http-server")]
            http.wait().await;
            // An upgrade may still be in progress when shutdown starts.
            #[cfg(feature = "http-server")]
            ws.wait().await;
        };
        let drained = tokio::time::timeout(grace, async {
            tokio::join!(wait, self.drain_cluster_registration(drain));
        })
        .await;
        if drained.is_err() {
            warn!(
                remaining = servers.len(),
                "server shutdown grace period expired"
            );
            #[cfg(feature = "http-server")]
            force_http.cancel();
            servers.shutdown().await;
            // No accept loops remain. Let cancellation drop the in-flight
            // futures before releasing their dependencies.
            #[cfg(feature = "http-server")]
            http.wait().await;
            #[cfg(feature = "http-server")]
            ws.wait().await;
        }
        let cleanup = graceful_shutdown(&mut self.registry, &shutdown).await;
        if let Some(guard) = self.otel_guard.take() {
            guard.shutdown();
        }
        result.and(cleanup)
    }

    async fn start(
        &mut self,
        token: &CancellationToken,
        #[cfg(feature = "http-server")] ws_tracker: &Arc<WsTracker>,
        #[cfg(feature = "http-server")] http: &HttpTasks,
    ) -> Result<(), AppError> {
        #[cfg(not(any(
            feature = "cluster",
            feature = "http-server",
            feature = "tcp-server",
            feature = "grpc"
        )))]
        let _ = token;
        let cluster_config = self.config.plugins.cluster.clone();
        let external = cluster_config.is_external();
        #[cfg(not(feature = "cluster"))]
        if cluster_config.is_cluster() && !external {
            return Err(AppError::new(
                ErrorCode::ClusterBackendUnsupported,
                "built-in cluster discovery requires feature cluster",
            ));
        }
        #[cfg(feature = "cluster")]
        let backend = resolve_backend(&cluster_config)?;

        info!(
            app = %self.config.app.name,
            version = %self.config.app.version,
            cluster_mode = %cluster_config.mode,
            cluster_backend = %cluster_config.backend,
            listeners = self.config.plugins.net.listeners.len(),
            "application starting"
        );

        // Hold the actual sockets until all binds succeed. Probing and then
        // rebinding in a background task would leave a race with other processes.
        let mut sockets = Vec::new();
        for listener in &self.config.plugins.net.listeners {
            #[cfg(not(feature = "http-server"))]
            if listener.protocol == ListenerProtocol::Http {
                return Err(AppError::new(
                    ErrorCode::ServerStartFailed,
                    "HTTP requires feature http-server",
                ));
            }
            #[cfg(not(feature = "tcp-server"))]
            if matches!(
                listener.protocol,
                ListenerProtocol::Tcp | ListenerProtocol::Trpc
            ) {
                return Err(AppError::new(
                    ErrorCode::ServerStartFailed,
                    "TCP and tRPC require feature tcp-server",
                ));
            }
            #[cfg(feature = "tcp-server")]
            if listener.protocol == ListenerProtocol::Tcp {
                if !self.tcp_handlers.contains_key(&listener.name) {
                    return Err(AppError::new(
                        ErrorCode::ServerStartFailed,
                        format!("TCP listener '{}' has no handler", listener.name),
                    ));
                }
                if let Some(tcp) = &listener.tcp {
                    for step in &tcp.pipeline {
                        if self.transform_registry.get(&step.transform).is_none() {
                            return Err(AppError::new(
                                ErrorCode::ServerStartFailed,
                                format!("unknown TCP transform '{}'", step.transform),
                            ));
                        }
                    }
                }
            }
            #[cfg(not(feature = "grpc"))]
            if listener.protocol == ListenerProtocol::Grpc {
                return Err(AppError::new(
                    ErrorCode::ServerStartFailed,
                    "gRPC requires feature grpc",
                ));
            }
            sockets.push(bind_listener(&listener.name, &listener.bind).await?);
        }
        #[cfg(feature = "cluster")]
        let cluster_listener =
            if !external && cluster_config.is_cluster() && cluster_config.is_main() {
                Some(bind_listener("cluster", &cluster_config.main_address).await?)
            } else {
                None
            };
        // Validate required capabilities before advertising the node.
        let ctx = PluginContext::new(self.config.clone());
        #[cfg(feature = "timer")]
        let (ctx, timer_ready) = {
            let mut ctx = ctx;
            let ready = crate::timer::startup_gate(&mut ctx);
            (ctx, ready)
        };
        let ctx = self.build_plugins(ctx).await?;

        if external && ctx.get::<Arc<dyn rinfra_core::NodeRegistry>>().is_none() {
            return Err(AppError::new(
                ErrorCode::ClusterBackendUnsupported,
                "external discovery requires a plugin providing NodeRegistry",
            ));
        }
        #[cfg(feature = "cluster")]
        let cluster = self
            .prepare_cluster(&cluster_config, backend, cluster_listener, &sockets)
            .await?;

        let state = self.finish_build(ctx)?;
        #[cfg(any(feature = "http-server", feature = "cluster"))]
        let mut state = state;
        #[cfg(feature = "http-server")]
        state.set(crate::health::ShutdownSignal(token.clone()));

        #[cfg(feature = "cluster")]
        install_cluster_state(&mut state, std::mem::take(&mut self.cluster_handles));

        #[cfg(feature = "metrics")]
        if let Some(handle) = self.metrics_handle.clone() {
            state.set(handle);
        }

        let state = Arc::new(state);
        self.state = Some(state.clone());
        let listeners = self.config.plugins.net.listeners.clone();

        // Build built-in TCP middlewares from AppState (e.g., audit).
        #[cfg(feature = "tcp-server")]
        if let Some(audit) = state.audit_logger() {
            self.extra_tcp_middlewares
                .push(Arc::new(crate::net::AuditTcpMiddleware::new(audit.clone())));
        }

        // Build *all* fallible listener components before publishing Online.
        // A bad middleware on even the last listener must leave the old node
        // discoverable and no earlier listener serving a partial application.
        let mut prepared = Vec::with_capacity(sockets.len());
        for (listener, socket) in listeners.iter().zip(sockets) {
            #[cfg(feature = "http-server")]
            let router = if listener.protocol == ListenerProtocol::Http {
                Some(HttpServer::try_build_router(&listener.name, || {
                    self.prepare_http_router(listener, &state, token, ws_tracker)
                })?)
            } else {
                None
            };
            #[cfg(not(feature = "http-server"))]
            let router = ();
            prepared.push((listener, socket, router));
        }

        #[cfg(feature = "cluster")]
        self.activate_cluster(cluster, &cluster_config, token)
            .await?;
        for (listener, socket, router) in prepared {
            #[cfg(not(feature = "http-server"))]
            let _ = router;
            #[cfg(not(any(feature = "http-server", feature = "tcp-server", feature = "grpc")))]
            let _ = &socket;
            match listener.protocol {
                #[cfg(not(feature = "http-server"))]
                ListenerProtocol::Http => unreachable!("checked before binding"),
                #[cfg(not(feature = "tcp-server"))]
                ListenerProtocol::Tcp | ListenerProtocol::Trpc => unreachable!("checked before binding"),
                #[cfg(feature = "http-server")]
                ListenerProtocol::Http => {
                    let router = router.expect("HTTP router prepared before activation");
                    let cancel = token.clone();
                    let name = listener.name.clone();
                    let http = http.clone();
                    self.servers.spawn(async move {
                        info!(listener = %name, protocol = "http", "listener started");
                        HttpServer::serve(socket, router, cancel, http).await
                    });
                }
                #[cfg(feature = "tcp-server")]
                ListenerProtocol::Tcp => {
                    self.start_tcp_listener(listener, socket, token);
                }
                ListenerProtocol::Grpc => {
                    #[cfg(feature = "grpc")]
                    self.start_grpc_listener(listener, socket, &state, token);
                    #[cfg(not(feature = "grpc"))]
                    unreachable!("checked before binding");
                }
                #[cfg(feature = "tcp-server")]
                ListenerProtocol::Trpc => {
                    self.start_trpc_listener(listener, socket, token);
                }
            }
        }

        // On any earlier error the sender drops without opening the gate.
        #[cfg(feature = "timer")]
        timer_ready.send_replace(true);
        Ok(())
    }

    #[cfg(feature = "cluster")]
    async fn prepare_cluster(
        &mut self,
        config: &ClusterPluginConfigs,
        backend: ClusterBackend,
        socket: Option<TcpListener>,
        listeners: &[TcpListener],
    ) -> Result<PreparedCluster, AppError> {
        if !config.is_cluster() {
            return Ok(PreparedCluster::Standalone);
        }
        info!(backend = backend.as_str(), role = %config.role, "preparing cluster discovery");
        match backend {
            ClusterBackend::External => Ok(PreparedCluster::Standalone),
            ClusterBackend::Embedded if config.is_main() => {
                let registry = Arc::new(ConnectedRegistry::new(config.offline_ttl_secs));
                self.cluster_handles.registry = Some(registry.clone());
                self.cluster_handles.status_writer = Some(registry.clone());
                Ok(PreparedCluster::Main(
                    registry,
                    socket.expect("bound main socket"),
                ))
            }
            ClusterBackend::Embedded => {
                let conn = ClusterConnection::new(
                    config,
                    self.local_endpoints(listeners)?,
                    self.node_metadata.clone(),
                );
                let cached = conn.cached_nodes();
                self.cluster_handles.registry = Some(Arc::new(cached.clone()));
                self.cluster_handles.legacy_cached = Some(cached);
                Ok(PreparedCluster::Worker(conn))
            }
            #[cfg(feature = "cluster-etcd")]
            ClusterBackend::Etcd => {
                let registry = EtcdRegistry::connect(&config.etcd).await?;
                self.cluster_handles.registry = Some(registry.clone());
                self.cluster_handles.status_writer = Some(registry.clone());
                self.cluster_handles.backend = Some(registry.clone());
                self.cluster_etcd = Some(registry.clone());
                Ok(PreparedCluster::Etcd(
                    registry,
                    socket,
                    self.local_endpoints(listeners)?,
                ))
            }
            #[cfg(not(feature = "cluster-etcd"))]
            ClusterBackend::Etcd => Err(etcd_feature_missing()),
        }
    }

    #[cfg(feature = "cluster")]
    async fn activate_cluster(
        &mut self,
        cluster: PreparedCluster,
        config: &ClusterPluginConfigs,
        token: &CancellationToken,
    ) -> Result<(), AppError> {
        match cluster {
            PreparedCluster::Standalone => {}
            PreparedCluster::Main(registry, socket) => {
                registry.clone().spawn_reaper(token.clone());
                let server = ClusterServer::new(
                    registry,
                    config.cluster_token.clone(),
                    config.ping_interval_secs,
                );
                let cancel = token.clone();
                self.servers
                    .spawn(async move { server.serve(socket, cancel).await });
            }
            PreparedCluster::Worker(conn) => {
                self.servers
                    .spawn(conn.connect_managed(token.clone()).await?);
            }
            #[cfg(feature = "cluster-etcd")]
            PreparedCluster::Etcd(registry, socket, endpoints) => {
                self.activate_etcd_cluster(registry, config, token, socket, endpoints)
                    .await?;
            }
        }
        Ok(())
    }

    #[cfg(feature = "cluster-etcd")]
    async fn activate_etcd_cluster(
        &mut self,
        registry: Arc<EtcdRegistry>,
        config: &ClusterPluginConfigs,
        token: &CancellationToken,
        socket: Option<TcpListener>,
        endpoints: Vec<Endpoint>,
    ) -> Result<(), AppError> {
        #[cfg(feature = "cluster")]
        use rinfra_core::cluster::{NodeInfo, NodeRole, NodeStatus, ServiceRegistrar};

        // Both settings below are honoured under embedded and inert here. Warning
        // is the point: an operator who tuned them expects them to have an effect,
        // and silence would leave that belief intact.
        if config.offline_ttl_secs != ClusterPluginConfigs::default().offline_ttl_secs {
            warn!(
                offline_ttl_secs = config.offline_ttl_secs,
                lease_ttl_secs = config.etcd.lease_ttl_secs,
                "offline_ttl_secs has no effect under the etcd backend; \
                 node lifetime is governed by lease_ttl_secs"
            );
        }
        if !config.is_main() && !config.main_address.is_empty() {
            warn!(
                main_address = %config.main_address,
                "main_address is ignored for a worker under the etcd backend; \
                 no connection to the main node will be opened"
            );
        }

        let node_id = if config.node_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            config.node_id.clone()
        };
        let role = if config.is_main() {
            NodeRole::Main
        } else {
            NodeRole::Worker
        };
        let role_label = if config.is_main() { "main" } else { "worker" };

        let node = NodeInfo {
            id: node_id.clone(),
            role,
            endpoints,
            metadata: self.node_metadata.clone(),
            status: NodeStatus::Online,
            last_seen_unix_ms: rinfra_core::cluster::now_unix_ms(),
        };
        let handle = ServiceRegistrar::register(registry.as_ref(), &node).await?;

        info!(
            role = role_label,
            node_id = %node_id,
            lease_id = handle.liveness_token,
            lease_ttl_secs = config.etcd.lease_ttl_secs,
            "registered node in etcd"
        );

        registry.clone().spawn_background(token.clone());

        // The main node keeps serving the TCP protocol so the language SDKs stay
        // unchanged; it is a stateless gateway here, reading and writing etcd on
        // the client's behalf.
        if config.is_main() {
            let server = ClusterServer::with_registrar(
                registry.clone(),
                registry.clone(),
                config.cluster_token.clone(),
                config.ping_interval_secs,
            );
            let socket = socket.expect("main socket bound before registration");
            let cancel = token.clone();
            self.servers
                .spawn(async move { server.serve(socket, cancel).await });
        }

        Ok(())
    }

    /// Shutdown sequence for this node's own registration: announce `Draining`,
    /// let in-flight requests finish, then drop the registration.
    ///
    /// A no-op under the embedded backend, where the worker's own protocol
    /// connection performs the same sequence over TCP.
    async fn drain_cluster_registration(&mut self, drain_wait: Duration) {
        #[cfg(feature = "cluster-etcd")]
        {
            #[cfg(feature = "cluster")]
            use rinfra_core::cluster::{NodeStatus, ServiceRegistrar};

            let Some(etcd) = self.cluster_etcd.take() else {
                return;
            };

            if !drain_wait.is_zero() {
                for handle in etcd.registrations().await {
                    if let Err(e) = etcd
                        .set_registration_status(&handle, NodeStatus::Draining)
                        .await
                    {
                        // Not retried: lease expiry already cleans up, and holding
                        // shutdown open for an unreachable etcd helps nobody.
                        warn!(
                            node_id = %handle.node_id,
                            error_code = %e.code,
                            error = %e.message,
                            "failed to announce draining to etcd, falling back to lease expiry"
                        );
                    }
                }
                info!(
                    drain_wait_secs = drain_wait.as_secs(),
                    "announced draining, waiting for in-flight requests"
                );
                tokio::time::sleep(drain_wait).await;
            }

            etcd.revoke_all().await;
            info!("revoked etcd leases held by this node");
        }

        #[cfg(not(feature = "cluster-etcd"))]
        let _ = drain_wait;
    }

    /// Sockets are bound in configuration order. Keep the configured host
    /// (including DNS names) but advertise the port the OS actually assigned.
    #[cfg(feature = "cluster")]
    fn local_endpoints(&self, sockets: &[TcpListener]) -> Result<Vec<Endpoint>, AppError> {
        let hostname = crate::cluster::local_hostname().filter(|name| !name.is_empty());
        self.config
            .plugins
            .net
            .listeners
            .iter()
            .zip(sockets)
            .map(|(listener, socket)| {
                let bound = socket.local_addr().map_err(|e| {
                    AppError::with_source(
                        ErrorCode::ServerBindFailed,
                        format!("cannot determine bound address for '{}'", listener.name),
                        e,
                    )
                })?;
                let address = match listener.bind.rsplit_once(':') {
                    Some((host, _)) => {
                        let host = match host {
                            "0.0.0.0" | "127.0.0.1" | "[::]" => hostname.as_deref().unwrap_or(host),
                            _ => host,
                        };
                        format!("{host}:{}", bound.port())
                    }
                    None => bound.to_string(),
                };
                Ok(Endpoint {
                    protocol: format!("{:?}", listener.protocol).to_lowercase(),
                    address,
                })
            })
            .collect()
    }

    #[cfg(feature = "http-server")]
    fn prepare_http_router(
        &mut self,
        listener: &ListenerConfig,
        state: &Arc<AppState>,
        token: &CancellationToken,
        ws_tracker: &Arc<WsTracker>,
    ) -> Result<Router, AppError> {
        let plugins = &state.config.plugins;
        let health = &plugins.health;
        let health_enabled = health.enabled
            && (health.listeners.is_empty() || health.listeners.contains(&listener.name));
        let http_opts = listener.http.clone().unwrap_or_default();

        // Build middleware registry from config
        let mut mw_registry = rinfra_core::net::middleware::HttpMiddlewareRegistry::new();
        // Propagated on purpose: a security middleware whose prerequisites are
        // missing must abort startup rather than be silently skipped.
        let builtin_mws = builtin_http_middlewares(
            &http_opts.middleware,
            &plugins.metrics,
            plugins.telemetry.enabled,
            state,
        )?;
        for mw in builtin_mws {
            mw_registry.register(mw)?;
        }
        for mw in &self.extra_http_middlewares {
            mw_registry.register(mw.clone())?;
        }

        if !mw_registry.is_empty() {
            let mw_names: Vec<&str> = mw_registry.sorted().iter().map(|m| m.name()).collect();
            info!(
                listener = %listener.name,
                middleware = ?mw_names,
                "http middleware pipeline"
            );
        }

        let mut server = HttpServer::new(listener.bind.clone())
            .with_health_path(health_enabled.then(|| health.path.clone()))
            .with_middleware_registry(mw_registry);

        if let Some(fns) = self.http_routers.remove(&listener.name) {
            for f in fns {
                server = server.merge_router(f(state.clone()));
            }
        }

        if health_enabled {
            server = server.merge_router(crate::health::health_router(state.clone()));
        }

        let ws_handler = self.ws_handlers.remove(&listener.name);
        if let Some(ws_h) = ws_handler {
            if http_opts.ws.enabled {
                let ws_config = http_opts.ws.clone();
                let ws_router = Router::new()
                    .route(
                        "/ws",
                        axum::routing::get(ws_upgrade_handler).with_state(ws_h),
                    )
                    .layer(axum::extract::Extension(token.clone()))
                    .layer(axum::extract::Extension(ws_config))
                    .layer(axum::extract::Extension(ws_tracker.clone()));

                server = server.merge_router(ws_router);
            } else {
                warn!(
                    listener = %listener.name,
                    "ws handler registered but ws.enabled=false, ignoring"
                );
            }
        }

        let mut router = server.assemble_router()?;
        for layer in self
            .http_layers
            .remove(&listener.name)
            .into_iter()
            .flatten()
        {
            router = layer(router);
        }
        Ok(router)
    }

    #[cfg(feature = "tcp-server")]
    fn start_tcp_listener(
        &mut self,
        listener: &ListenerConfig,
        socket: TcpListener,
        token: &CancellationToken,
    ) {
        let handler = self
            .tcp_handlers
            .remove(&listener.name)
            .expect("validated TCP handler");
        let tcp_opts = listener.tcp.clone().unwrap_or_default();
        let pipeline = tcp_opts
            .pipeline
            .iter()
            .map(|step| {
                self.transform_registry
                    .get(&step.transform)
                    .expect("validated TCP transform")
                    .clone()
            })
            .collect();

        let middlewares = self.extra_tcp_middlewares.clone();

        let server = TcpServer::new(listener.bind.clone(), listener.name.clone(), handler)
            .with_max_frame_size(tcp_opts.max_frame_size)
            .with_pipeline(pipeline)
            .with_middlewares(middlewares);

        let cancel = token.clone();
        self.servers
            .spawn(async move { server.serve(socket, cancel).await });
    }

    #[cfg(feature = "grpc")]
    fn start_grpc_listener(
        &mut self,
        listener: &ListenerConfig,
        socket: TcpListener,
        _state: &Arc<AppState>,
        token: &CancellationToken,
    ) {
        let grpc = GrpcServer::new(listener.bind.clone());
        let service_fns = self.grpc_services.remove(&listener.name);
        let notify = grpc.shutdown_handle();
        let cancel = token.clone();

        self.servers.spawn(async move {
            let serving = grpc.serve(socket, |mut router| {
                for f in service_fns.into_iter().flatten() {
                    router = f(router);
                }
                router
            });
            tokio::pin!(serving);
            tokio::select! {
                result = &mut serving => result,
                _ = cancel.cancelled() => {
                    notify.notify_one();
                    serving.await
                }
            }
        });
    }

    #[cfg(feature = "tcp-server")]
    fn start_trpc_listener(
        &mut self,
        listener: &ListenerConfig,
        socket: TcpListener,
        token: &CancellationToken,
    ) {
        let entries = self
            .trpc_services
            .remove(&listener.name)
            .unwrap_or_default();
        if entries.is_empty() {
            warn!(listener = %listener.name, "trpc listener has no services");
        }

        let handler = Arc::new(TrpcHandler::with_services(entries));

        let tcp_opts = listener.tcp.clone().unwrap_or_default();
        let server = TcpServer::new(listener.bind.clone(), listener.name.clone(), handler)
            .with_max_frame_size(tcp_opts.max_frame_size);

        let cancel = token.clone();
        self.servers
            .spawn(async move { server.serve(socket, cancel).await });
    }
}

impl ApplicationBuilder {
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

    pub fn config_path(mut self, path: impl Into<String>) -> Self {
        self.config_path = Some(path.into());
        self
    }

    pub fn config(mut self, config: RinfraConfig) -> Self {
        self.config = Some(config);
        self
    }

    pub fn plugin(mut self, plugin: Box<dyn Plugin>) -> Self {
        self.extra_plugins.push(plugin);
        self
    }

    /// Replace the built-in with this manifest name at its original position.
    /// Dependencies built later will see the replacement during their build.
    pub fn replace_plugin(mut self, plugin: Box<dyn Plugin>) -> Self {
        self.replacements.push(plugin);
        self
    }

    #[cfg(feature = "http-server")]
    pub fn http_router(
        mut self,
        listener: &str,
        f: impl FnOnce(Arc<AppState>) -> Router + Send + 'static,
    ) -> Self {
        self.http_routers
            .entry(listener.to_string())
            .or_default()
            .push(Box::new(f));
        self
    }

    /// Apply a native Axum transformation (for example |r| r.layer(layer))
    /// to the complete router of just this listener, in registration order.
    #[cfg(feature = "http-server")]
    pub fn map_http_router(
        mut self,
        listener: &str,
        layer: impl FnOnce(Router) -> Router + Send + 'static,
    ) -> Self {
        self.http_layers
            .entry(listener.into())
            .or_default()
            .push(Box::new(layer));
        self
    }

    #[cfg(feature = "http-server")]
    pub fn ws_handler(mut self, listener: &str, handler: Arc<dyn WsHandler>) -> Self {
        self.ws_handlers.insert(listener.to_string(), handler);
        self
    }

    #[cfg(feature = "tcp-server")]
    pub fn tcp_handler(mut self, listener: &str, handler: Arc<dyn TcpHandler>) -> Self {
        self.tcp_handlers.insert(listener.to_string(), handler);
        self
    }

    #[cfg(feature = "grpc")]
    pub fn grpc_service(
        mut self,
        listener: &str,
        f: impl FnOnce(TonicRouter) -> TonicRouter + Send + 'static,
    ) -> Self {
        self.grpc_services
            .entry(listener.to_string())
            .or_default()
            .push(Box::new(f));
        self
    }

    #[cfg(feature = "tcp-server")]
    pub fn trpc_service<F, Fut>(mut self, listener: &str, name: &str, handler: F) -> Self
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Vec<u8>, AppError>> + Send + 'static,
    {
        let wrapped: Arc<
            dyn Fn(
                    Vec<u8>,
                ) -> std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<Vec<u8>, AppError>> + Send>,
                > + Send
                + Sync,
        > = Arc::new(move |payload| Box::pin(handler(payload)));

        self.trpc_services
            .entry(listener.to_string())
            .or_default()
            .push((name.to_string(), wrapped));
        self
    }

    #[cfg(feature = "http-server")]
    pub fn http_middleware(
        mut self,
        mw: Arc<dyn rinfra_core::net::middleware::HttpMiddleware>,
    ) -> Self {
        self.extra_http_middlewares.push(mw);
        self
    }

    #[cfg(feature = "tcp-server")]
    pub fn tcp_middleware(mut self, mw: Arc<dyn rinfra_core::net::tcp::TcpMiddleware>) -> Self {
        self.extra_tcp_middlewares.push(mw);
        self
    }

    #[cfg(feature = "tcp-server")]
    pub fn byte_transform(mut self, transform: Arc<dyn ByteTransform>) -> Self {
        self.extra_transforms.push(transform);
        self
    }

    pub fn node_metadata(mut self, metadata: HashMap<String, String>) -> Self {
        self.node_metadata = metadata;
        self
    }

    pub fn build(self) -> Result<Application, AppError> {
        let config = if let Some(config) = self.config {
            config
        } else if let Some(path) = &self.config_path {
            let p = Path::new(path);
            if p.exists() {
                config_loader::load_with_env(p)?
            } else {
                info!(path = %path, "config file not found, using defaults");
                let mut cfg = RinfraConfig::default();
                config_loader::apply_env_overrides(&mut cfg);
                cfg
            }
        } else {
            let mut cfg = RinfraConfig::default();
            config_loader::apply_env_overrides(&mut cfg);
            cfg
        };

        // Runs on every path into `build()` — file, defaults, and a config
        // injected programmatically via `.config(cfg)` — and before telemetry
        // starts, so an unusable value fails the process instead of degrading
        // a component at runtime.
        let plugins = configured_plugins(&config, self.extra_plugins, self.replacements)?;

        let telemetry_init =
            telemetry::init_telemetry(&config.plugins.telemetry, &config.app.name)?;

        #[cfg(feature = "logging")]
        init_observability(
            &config.plugins.log,
            #[cfg(feature = "telemetry")]
            telemetry_init.otel_layer,
        )?;

        let otel_guard = telemetry_init.guard;

        #[cfg(feature = "tcp-server")]
        let transform_registry = {
            let mut transform_registry = TransformRegistry::new();
            for c in crate::compress::builtin_compressors() {
                transform_registry.register(Arc::new(CompressorTransform(c)))?;
            }
            for t in self.extra_transforms {
                transform_registry.register(t)?;
            }
            let transform_names = transform_registry.names();
            if !transform_names.is_empty() {
                info!(transforms = ?transform_names, "byte transforms registered");
            }

            transform_registry
        };

        #[cfg(feature = "metrics")]
        let metrics_handle = if config.plugins.metrics.enabled {
            match crate::metrics::init_metrics() {
                Ok(handle) => Some(handle),
                Err(e) => {
                    error!(error = %e, "failed to init prometheus metrics");
                    None
                }
            }
        } else {
            None
        };

        Ok(Application {
            state: None,
            resources: self.resources,
            config,
            registry: PluginRegistry::new(),
            servers: JoinSet::new(),
            plugins,
            #[cfg(feature = "http-server")]
            http_routers: self.http_routers,
            #[cfg(feature = "http-server")]
            http_layers: self.http_layers,
            #[cfg(feature = "http-server")]
            ws_handlers: self.ws_handlers,
            #[cfg(feature = "tcp-server")]
            tcp_handlers: self.tcp_handlers,
            #[cfg(feature = "grpc")]
            grpc_services: self.grpc_services,
            #[cfg(feature = "tcp-server")]
            trpc_services: self.trpc_services,
            #[cfg(feature = "cluster")]
            node_metadata: self.node_metadata,
            #[cfg(feature = "cluster")]
            cluster_handles: ClusterHandles::default(),
            #[cfg(feature = "cluster-etcd")]
            cluster_etcd: None,
            #[cfg(feature = "tcp-server")]
            transform_registry,
            #[cfg(feature = "http-server")]
            extra_http_middlewares: self.extra_http_middlewares,
            #[cfg(feature = "tcp-server")]
            extra_tcp_middlewares: self.extra_tcp_middlewares,
            #[cfg(feature = "metrics")]
            metrics_handle,
            otel_guard,
        })
    }
}

async fn bind_listener(name: &str, address: &str) -> Result<TcpListener, AppError> {
    TcpListener::bind(address).await.map_err(|error| {
        AppError::new(
            ErrorCode::ServerBindFailed,
            format!("listener '{name}' bind {address}: {error}"),
        )
    })
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();

    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = sigterm.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        ctrl_c.await.ok();
    }
}

async fn graceful_shutdown(
    registry: &mut PluginRegistry,
    shutdown_config: &rinfra_core::config::ShutdownConfig,
) -> Result<(), AppError> {
    info!("starting graceful shutdown");
    let component_timeout = Duration::from_secs(shutdown_config.component_timeout_secs);
    registry.shutdown_all(component_timeout).await?;
    info!("graceful shutdown complete");
    Ok(())
}

#[cfg(all(
    test,
    feature = "cluster",
    feature = "http-server",
    feature = "tcp-server"
))]
mod tests {
    use super::*;
    use rinfra_core::error::ErrorCode;

    #[cfg(all(feature = "memory-cache", feature = "redis"))]
    #[tokio::test]
    async fn replacing_redis_supplies_the_multilevel_plugin_before_app_state_is_built() {
        use rinfra_core::PluginManifest;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct Replacement(PluginManifest, Arc<AtomicBool>);

        #[async_trait::async_trait]
        impl Plugin for Replacement {
            fn manifest(&self) -> &PluginManifest {
                &self.0
            }

            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let layer = Arc::new(crate::MemoryCache::new(&ctx.config().plugins.cache.memory));
                ctx.register_cache("redis", layer)
            }

            async fn shutdown(&self) -> Result<(), AppError> {
                self.1.store(true, Ordering::SeqCst);
                Ok(())
            }
        }

        let stopped = Arc::new(AtomicBool::new(false));
        let mut config = RinfraConfig::default();
        config.plugins.cache.redis.enabled = true;
        config.plugins.cache.redis.required = true;
        config.plugins.cache.redis.url = "invalid-url".into();
        config.plugins.cache.multilevel.enabled = true;
        let mut app = Application::builder()
            .config(config)
            .replace_plugin(Box::new(Replacement(
                PluginManifest::new("cache.redis", "custom", "test"),
                stopped.clone(),
            )))
            .build()
            .unwrap();
        let state = app.build_with_plugins().await.unwrap();
        assert_eq!(app.registry().get("cache.redis").unwrap().version, "custom");
        assert!(state.get::<Arc<crate::RedisCache>>().is_none());
        assert!(Arc::ptr_eq(
            state.cache().unwrap(),
            state.cache_named("multilevel").unwrap()
        ));
        state.cache().unwrap().set("key", vec![1]).await.unwrap();
        for layer in ["memory", "redis"] {
            assert_eq!(
                state.cache_named(layer).unwrap().get("key").await.unwrap(),
                Some(vec![1])
            );
        }
        app.registry
            .shutdown_all(Duration::from_secs(1))
            .await
            .unwrap();
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[test]
    fn accidental_builtin_override_is_rejected() {
        let result = Application::builder()
            .plugin(Box::new(crate::plugin::InMemoryBusPlugin::new()))
            .build();
        assert_eq!(
            result.err().unwrap().code,
            ErrorCode::PluginAlreadyRegistered
        );
    }

    #[tokio::test]
    async fn shutdown_finishes_in_flight_http_before_plugin_cleanup() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::Notify;

        struct Resource(rinfra_core::PluginManifest, Arc<AtomicBool>);
        #[async_trait::async_trait]
        impl Plugin for Resource {
            fn manifest(&self) -> &rinfra_core::PluginManifest {
                &self.0
            }
            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let closed = self.1.clone();
                ctx.add_shutdown_hook(move || async move {
                    closed.store(true, Ordering::SeqCst);
                    Ok(())
                });
                Ok(())
            }
        }

        let address = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let mut config = RinfraConfig::default();
        config.plugins.net.listeners = vec![ListenerConfig {
            name: "http".into(),
            bind: address.to_string(),
            protocol: ListenerProtocol::Http,
            http: None,
            tcp: None,
        }];
        config.runtime.shutdown.grace_period_secs = 2;
        let closed = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(Notify::new());
        let entered = stop.clone();
        let resource = closed.clone();
        let app = Application::builder()
            .config(config)
            .plugin(Box::new(Resource(
                rinfra_core::PluginManifest::new("resource", "1", ""),
                closed.clone(),
            )))
            .http_router("http", move |state| {
                let shutdown = state
                    .get::<crate::health::ShutdownSignal>()
                    .unwrap()
                    .0
                    .clone();
                Router::new().route(
                    "/slow",
                    axum::routing::get(move || async move {
                        entered.notify_one();
                        shutdown.cancelled().await;
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        assert!(!resource.load(Ordering::SeqCst));
                        "done"
                    }),
                )
            })
            .build()
            .unwrap();

        let client = async {
            let mut stream = loop {
                match tokio::net::TcpStream::connect(address).await {
                    Ok(s) => break s,
                    Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            };
            stream
                .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            assert!(response.ends_with("done"), "{response}");
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let (result, ()) = tokio::join!(app.run_until(stop.notified()), client);
            result.unwrap();
        })
        .await
        .unwrap();
        assert!(closed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn shutdown_drops_stuck_http_work_before_plugin_cleanup() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::Notify;

        struct Resource(rinfra_core::PluginManifest, CancellationToken);
        #[async_trait::async_trait]
        impl Plugin for Resource {
            fn manifest(&self) -> &rinfra_core::PluginManifest {
                &self.0
            }
            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let dropped = self.1.clone();
                ctx.add_shutdown_hook(move || async move {
                    assert!(
                        dropped.is_cancelled(),
                        "HTTP work outlived its dependencies"
                    );
                    Ok(())
                });
                Ok(())
            }
        }
        struct StuckSocket(Arc<Notify>, CancellationToken);

        #[async_trait::async_trait]
        impl WsHandler for StuckSocket {
            async fn on_open(
                &self,
                _: rinfra_core::net::ws::WsConnectParams,
            ) -> Result<(), AppError> {
                let _guard = self.1.clone().drop_guard();
                self.0.notify_one();
                std::future::pending().await
            }

            async fn on_message(
                &self,
                _: rinfra_core::net::ws::WsMessage,
            ) -> Result<Option<rinfra_core::net::ws::WsMessage>, AppError> {
                unreachable!()
            }
        }

        for (streaming, websocket) in [(false, false), (true, false), (false, true)] {
            let address = TcpListener::bind("127.0.0.1:0")
                .await
                .unwrap()
                .local_addr()
                .unwrap();
            let mut config = RinfraConfig::default();
            config.plugins.net.listeners = vec![ListenerConfig {
                name: "http".into(),
                bind: address.to_string(),
                protocol: ListenerProtocol::Http,
                http: None,
                tcp: None,
            }];
            let mut http = rinfra_core::config::HttpListenerOptions::default();
            http.ws.enabled = websocket;
            config.plugins.net.listeners[0].http = Some(http);
            config.runtime.shutdown.grace_period_secs = 0;
            let stop = Arc::new(Notify::new());
            let entered = stop.clone();
            let dropped = CancellationToken::new();
            let builder = Application::builder()
                .config(config)
                .plugin(Box::new(Resource(
                    rinfra_core::PluginManifest::new("resource", "1", ""),
                    dropped.clone(),
                )));
            let app =
                if websocket {
                    builder.ws_handler("http", Arc::new(StuckSocket(entered, dropped)))
                } else {
                    builder.http_router("http", move |_| {
                        Router::new().route("/stuck", axum::routing::get(move || async move {
                        let guard = dropped.drop_guard();
                        if !streaming {
                            entered.notify_one();
                            std::future::pending::<()>().await;
                        }
                        axum::body::Body::from_stream(futures_util::stream::once(async move {
                            let _guard = guard;
                            entered.notify_one();
                            std::future::pending::<Result<bytes::Bytes, std::io::Error>>().await
                        }))
                    }))
                    })
                }
                .build()
                .unwrap();
            let client = async {
                let mut stream = loop {
                    if let Ok(s) = tokio::net::TcpStream::connect(address).await {
                        break s;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                let request = if websocket {
                    "GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
                } else {
                    "GET /stuck HTTP/1.1\r\nHost: localhost\r\n\r\n"
                };
                stream.write_all(request.as_bytes()).await.unwrap();
                let _ = stream.read_to_end(&mut Vec::new()).await;
            };
            tokio::time::timeout(Duration::from_secs(3), async {
                let (result, ()) = tokio::join!(app.run_until(stop.notified()), client);
                result.unwrap();
            })
            .await
            .unwrap();
        }
    }

    #[cfg(feature = "timer")]
    #[tokio::test]
    async fn application_timers_wait_for_successful_startup() {
        use rinfra_core::PluginManifest;
        use rinfra_core::timer::{TimerEngine, TimerHandler, TimerSchedule, TimerTask};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        #[derive(Default)]
        struct Handler {
            calls: AtomicUsize,
            fired: Notify,
        }

        #[async_trait::async_trait]
        impl TimerHandler for Handler {
            async fn handle(&self, _: &TimerTask) -> Result<(), AppError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.fired.notify_one();
                Ok(())
            }
        }

        struct EarlyTask(PluginManifest, Arc<Handler>, bool);

        #[async_trait::async_trait]
        impl Plugin for EarlyTask {
            fn manifest(&self) -> &PluginManifest {
                &self.0
            }

            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let engine = ctx.get::<Arc<crate::timer::SimpleTimerEngine>>().unwrap();
                let task = TimerTask::new("early", TimerSchedule::Delay { secs: 0 }, vec![]);
                engine.schedule(task, self.1.clone()).await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert_eq!(self.1.calls.load(Ordering::SeqCst), 0);
                if self.2 {
                    return Err(AppError::new(ErrorCode::Internal, "startup failed"));
                }
                Ok(())
            }
        }

        for fail in [true, false] {
            let mut cfg = RinfraConfig::default();
            cfg.plugins.net.listeners.clear();
            cfg.plugins.timer.enabled = true;
            let handler = Arc::new(Handler::default());
            let app = Application::builder()
                .config(cfg)
                .plugin(Box::new(EarlyTask(
                    PluginManifest::new("early", "1", "test"),
                    handler.clone(),
                    fail,
                )))
                .build()
                .unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(3),
                app.run_until(handler.fired.notified()),
            )
            .await
            .unwrap();
            assert_eq!(result.is_err(), fail);
            assert_eq!(handler.calls.load(Ordering::SeqCst), usize::from(!fail));
        }
    }

    #[cfg(feature = "timer")]
    #[tokio::test]
    async fn dropping_run_stops_managed_timers_and_cancels_in_flight_work() {
        use rinfra_core::PluginManifest;
        use rinfra_core::timer::{TimerEngine, TimerHandler, TimerSchedule, TimerTask};

        #[derive(Default)]
        struct Work {
            entered: tokio::sync::Notify,
            dropped: CancellationToken,
            stopped: CancellationToken,
        }
        #[async_trait::async_trait]
        impl TimerHandler for Work {
            async fn handle(&self, _: &TimerTask) -> Result<(), AppError> {
                let _guard = self.dropped.clone().drop_guard();
                self.entered.notify_one();
                std::future::pending().await
            }
        }
        struct Jobs(PluginManifest, Arc<Work>);
        #[async_trait::async_trait]
        impl Plugin for Jobs {
            fn manifest(&self) -> &PluginManifest {
                &self.0
            }
            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let stopped = self.1.stopped.clone();
                ctx.add_stop_hook(move || stopped.cancel());
                let engine = ctx.get::<Arc<crate::timer::SimpleTimerEngine>>().unwrap();
                let task = TimerTask::new("job", TimerSchedule::Delay { secs: 0 }, vec![]);
                engine.schedule(task, self.1.clone()).await
            }
        }
        let mut cfg = RinfraConfig::default();
        cfg.plugins.net.listeners.clear();
        cfg.plugins.timer.enabled = true;
        let work = Arc::new(Work::default());
        let app = Application::builder()
            .config(cfg)
            .plugin(Box::new(Jobs(
                PluginManifest::new("jobs", "1", "test"),
                work.clone(),
            )))
            .build()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                _ = work.entered.notified() => {}
                res = app.run_until(std::future::pending()) => panic!("early exit {res:?}"),
            }
            assert!(work.stopped.is_cancelled());
            work.dropped.cancelled().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shutdown_forces_stuck_server_to_stop_at_deadline() {
        let mut config = RinfraConfig::default();
        config.runtime.shutdown.grace_period_secs = 0;
        let mut app = Application::builder().config(config).build().unwrap();
        let stuck = app.servers.spawn(std::future::pending());
        tokio::time::timeout(
            Duration::from_secs(2),
            app.run_until(std::future::ready(())),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(stuck.is_finished());
    }

    fn worker_with_dynamic_listeners() -> RinfraConfig {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.cluster.mode = "cluster".into();
        cfg.plugins.cluster.role = "worker".into();
        cfg.plugins.cluster.node_id = "payments".into();
        cfg.plugins.cluster.drain_wait_secs = 0;
        cfg.plugins.net.listeners = (0..2)
            .map(|index| ListenerConfig {
                name: format!("api-{index}"),
                bind: "127.0.0.1:0".into(),
                protocol: ListenerProtocol::Http,
                http: None,
                tcp: None,
            })
            .collect();
        cfg
    }

    fn worker_with_invalid_second_listener() -> RinfraConfig {
        let mut cfg = worker_with_dynamic_listeners();
        let mut invalid = rinfra_core::config::HttpListenerOptions::default();
        invalid.middleware.auth.enabled = true;
        invalid.middleware.auth.jwt_secret_env = format!("UNSET_{}", uuid::Uuid::new_v4());
        cfg.plugins.net.listeners[1].http = Some(invalid);
        cfg
    }

    async fn check_worker_ports(
        cfg: RinfraConfig,
        registration: impl Future<Output = rinfra_core::cluster::NodeInfo>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut builder = Application::builder().config(cfg);
        for name in ["api-0", "api-1"] {
            builder = builder.http_router(name, move |_| {
                Router::new().route("/id", axum::routing::get(move || async move { name }))
            });
        }
        let app = builder.build().unwrap();
        let check = async {
            let node = registration.await;
            assert_eq!(node.endpoints.len(), 2);
            for (index, endpoint) in node.endpoints.iter().enumerate() {
                assert_eq!(endpoint.protocol, "http");
                let (_, port) = endpoint.address.rsplit_once(':').unwrap();
                let port = port.parse::<u16>().unwrap();
                assert_ne!(port, 0);
                let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
                    .await
                    .unwrap();
                stream
                    .write_all(b"GET /id HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).await.unwrap();
                assert!(response.ends_with(&format!("api-{index}")), "{response}");
            }
        };
        tokio::time::timeout(Duration::from_secs(5), app.run_until(check))
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn embedded_worker_advertises_bound_ports_in_listener_order() {
        let gateway = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = worker_with_dynamic_listeners();
        cfg.plugins.cluster.backend = "embedded".into();
        cfg.plugins.cluster.main_address = gateway.local_addr().unwrap().to_string();
        cfg.plugins.cluster.cluster_token = "test".into();
        let registry = Arc::new(ConnectedRegistry::new(30));
        let server = ClusterServer::new(registry.clone(), "test".into(), 5);
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let main = tokio::spawn(async move { server.serve(gateway, cancel).await });
        check_worker_ports(cfg, async {
            registry.get_node("payments").await.unwrap().unwrap()
        })
        .await;
        stop.cancel();
        main.await.unwrap().unwrap();
    }

    #[cfg(feature = "cluster-etcd")]
    #[tokio::test]
    #[ignore = "requires RINFRA_TEST_ETCD_URL"]
    async fn etcd_worker_advertises_bound_ports_in_listener_order() {
        let mut cfg = worker_with_dynamic_listeners();
        cfg.plugins.cluster.backend = "etcd".into();
        let etcd = &mut cfg.plugins.cluster.etcd;
        etcd.endpoints = vec![std::env::var("RINFRA_TEST_ETCD_URL").unwrap()];
        etcd.namespace = format!("/rinfra-test/{}", uuid::Uuid::new_v4());
        let etcd = etcd.clone();
        check_worker_ports(cfg, async {
            let observer = EtcdRegistry::connect(&etcd).await.unwrap();
            observer.get_node("payments").await.unwrap().unwrap()
        })
        .await;
    }

    #[tokio::test]
    async fn failed_listener_does_not_contact_the_embedded_gateway() {
        let gateway = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = worker_with_invalid_second_listener();
        cfg.plugins.cluster.backend = "embedded".into();
        cfg.plugins.cluster.main_address = gateway.local_addr().unwrap().to_string();
        cfg.plugins.cluster.cluster_token = "test".into();
        let app = Application::builder().config(cfg).build().unwrap();
        tokio::select! {
            _ = gateway.accept() => panic!("registration before middleware initialization"),
            result = app.run_until(std::future::pending()) => {
                let err = result.unwrap_err();
                assert!(matches!(err.code, ErrorCode::AuthJwtSecretMissing | ErrorCode::PluginInitFailed));
            }
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("startup stalled"),
        }
    }

    #[cfg(all(feature = "cluster-etcd", feature = "jwt-auth"))]
    #[tokio::test]
    #[ignore = "requires RINFRA_TEST_ETCD_URL"]
    async fn failed_listener_preserves_live_etcd_registration() {
        use rinfra_core::cluster::{NodeStatus, ServiceRegistrar};

        let mut cfg = worker_with_invalid_second_listener();
        cfg.plugins.cluster.backend = "etcd".into();
        let etcd = &mut cfg.plugins.cluster.etcd;
        etcd.endpoints = vec![std::env::var("RINFRA_TEST_ETCD_URL").unwrap()];
        etcd.namespace = format!("/rinfra-test/{}", uuid::Uuid::new_v4());
        let etcd = etcd.clone();
        let owner = EtcdRegistry::connect(&etcd).await.unwrap();
        let original = test_node("payments", NodeStatus::Online);
        let handle = owner.register(&original).await.unwrap();
        let app = Application::builder().config(cfg).build().unwrap();
        let err = app.run_until(std::future::pending()).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::AuthJwtSecretMissing);
        // A new client observes etcd directly, independent of the owner's mirror.
        let fresh = EtcdRegistry::connect(&etcd).await.unwrap();
        let live = fresh.get_node("payments").await.unwrap().unwrap();
        assert_eq!(live.status, NodeStatus::Online);
        assert_eq!(live.endpoints, original.endpoints);
        owner
            .set_registration_status(&handle, NodeStatus::Draining)
            .await
            .unwrap();
        owner.revoke_all().await;
    }

    #[tokio::test]
    async fn occupied_port_fails_run_before_other_listeners_start() {
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = RinfraConfig::default();
        config.plugins.net.listeners = vec![ListenerConfig {
            name: "busy".into(),
            bind: occupied.local_addr().unwrap().to_string(),
            protocol: ListenerProtocol::Http,
            http: None,
            tcp: None,
        }];
        let app = Application::builder().config(config).build().unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), app.run())
            .await
            .unwrap();
        assert_eq!(result.unwrap_err().code, ErrorCode::ServerBindFailed);
    }

    #[test]
    fn test_application_builder_default_config() {
        let app = Application::builder().build().unwrap();
        assert_eq!(app.config().app.name, "rinfra-app");
    }

    #[test]
    fn test_application_builder_custom_config() {
        let mut config = RinfraConfig::default();
        config.app.name = "test-app".to_string();
        let app = Application::builder().config(config).build().unwrap();
        assert_eq!(app.config().app.name, "test-app");
    }

    #[test]
    fn test_application_builder_missing_file_uses_defaults() {
        let app = Application::builder()
            .config_path("nonexistent.yaml")
            .build()
            .unwrap();
        assert_eq!(app.config().app.name, "rinfra-app");
    }

    #[test]
    fn test_cluster_config_standalone_default() {
        let config = RinfraConfig::default();
        assert_eq!(config.plugins.cluster.mode, "standalone");
        assert!(!config.plugins.cluster.is_cluster());
    }

    #[cfg(feature = "memory-cache")]
    #[tokio::test]
    async fn test_build_with_plugins_cache_enabled() {
        let mut config = RinfraConfig::default();
        config.plugins.cache.memory.enabled = true;
        let mut app = Application::builder().config(config).build().unwrap();
        let state = app.build_with_plugins().await.unwrap();
        assert!(state.cache().is_some());
    }

    #[tokio::test]
    async fn test_build_with_plugins_cache_disabled() {
        let mut config = RinfraConfig::default();
        config.plugins.cache.memory.enabled = false;
        let mut app = Application::builder().config(config).build().unwrap();
        let state = app.build_with_plugins().await.unwrap();
        assert!(state.cache().is_none());
    }

    #[test]
    fn test_builtin_plugins_registered() {
        let app = Application::builder().build().unwrap();
        assert!(!app.plugins.implementations.is_empty());
    }

    #[test]
    fn test_builder_http_router() {
        let app = Application::builder()
            .http_router("main", |_state| Router::new())
            .build()
            .unwrap();
        assert!(app.http_routers.contains_key("main"));
    }

    #[tokio::test]
    async fn test_worker_app_state_exposes_node_registry() {
        // Regression guard: worker nodes previously got no `NodeRegistry`, so
        // `state.node_registry()` returned `None` and callers had to reach for
        // the raw `ClusterNodeList`.
        let mut state = AppState::new(RinfraConfig::default());
        let cached = CachedNodeList::new();
        cached
            .replace(vec![
                test_node("online", rinfra_core::cluster::NodeStatus::Online),
                test_node("offline", rinfra_core::cluster::NodeStatus::Offline),
            ])
            .await;

        install_cluster_state(&mut state, worker_handles(cached));

        let registry = state
            .node_registry()
            .expect("worker must expose a node registry");
        assert_eq!(registry.list_nodes().await.unwrap().len(), 2);
        let found = registry
            .discover(&rinfra_core::cluster::DiscoveryFilter::default())
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "online");
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_worker_app_state_still_exposes_legacy_node_list() {
        let mut state = AppState::new(RinfraConfig::default());
        let cached = CachedNodeList::new();
        cached
            .replace(vec![test_node(
                "w1",
                rinfra_core::cluster::NodeStatus::Online,
            )])
            .await;

        install_cluster_state(&mut state, worker_handles(cached));

        let legacy = state
            .get::<ClusterNodeList>()
            .expect("legacy handle must stay available for one release");
        assert_eq!(legacy.0.read().await.len(), 1);
    }

    #[tokio::test]
    async fn test_main_app_state_exposes_node_registry() {
        let mut state = AppState::new(RinfraConfig::default());
        let registry = Arc::new(ConnectedRegistry::new(60));
        registry
            .register(
                "w1".into(),
                rinfra_core::cluster::NodeRole::Worker,
                vec![],
                HashMap::new(),
            )
            .await;

        install_cluster_state(
            &mut state,
            ClusterHandles {
                registry: Some(registry.clone()),
                status_writer: Some(registry),
                ..Default::default()
            },
        );

        assert_eq!(
            state
                .node_registry()
                .unwrap()
                .list_nodes()
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn test_standalone_app_state_has_no_node_registry() {
        let mut state = AppState::new(RinfraConfig::default());
        install_cluster_state(&mut state, ClusterHandles::default());
        assert!(state.node_registry().is_none());
    }

    #[tokio::test]
    async fn test_embedded_worker_state_has_no_status_writer() {
        // The admin API reads this absence as "this process cannot service a
        // status change", so an embedded worker must not publish one.
        let mut state = AppState::new(RinfraConfig::default());

        install_cluster_state(&mut state, worker_handles(CachedNodeList::new()));

        assert!(state.get::<Arc<dyn NodeStatusWriter>>().is_none());
    }

    #[test]
    fn test_embedded_state_has_no_backend_reporter() {
        // Embedded has no external dependency to report on; the admin API falls
        // back to the static embedded status when this handle is absent.
        let mut state = AppState::new(RinfraConfig::default());
        let registry = Arc::new(ConnectedRegistry::new(60));

        install_cluster_state(
            &mut state,
            ClusterHandles {
                registry: Some(registry.clone()),
                status_writer: Some(registry),
                ..Default::default()
            },
        );

        assert!(state.get::<Arc<dyn ClusterBackendReporter>>().is_none());
    }

    #[test]
    fn test_resolve_backend_default_returns_embedded() {
        let config = ClusterPluginConfigs::default();

        assert_eq!(resolve_backend(&config).unwrap(), ClusterBackend::Embedded);
    }

    #[test]
    fn test_resolve_backend_unknown_value_returns_unsupported() {
        let config = ClusterPluginConfigs {
            backend: "consul".into(),
            ..Default::default()
        };

        let err = resolve_backend(&config).unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterBackendUnsupported);
        assert!(
            err.message.contains("embedded|etcd"),
            "the message must list the accepted values, got: {}",
            err.message
        );
    }

    #[cfg(not(feature = "cluster-etcd"))]
    #[test]
    fn test_resolve_backend_etcd_without_feature_returns_unsupported() {
        let config = ClusterPluginConfigs {
            backend: "etcd".into(),
            ..Default::default()
        };

        let err = resolve_backend(&config).unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterBackendUnsupported);
        assert!(
            err.message.contains("--features cluster-etcd"),
            "the message must carry the command that fixes it, got: {}",
            err.message
        );
    }

    #[cfg(feature = "cluster-etcd")]
    #[test]
    fn test_resolve_backend_etcd_with_feature_returns_etcd() {
        let config = ClusterPluginConfigs {
            backend: "etcd".into(),
            ..Default::default()
        };

        assert_eq!(resolve_backend(&config).unwrap(), ClusterBackend::Etcd);
    }

    /// Handles as an embedded worker publishes them: a read-only view and the
    /// legacy list, with no write side.
    fn worker_handles(cached: CachedNodeList) -> ClusterHandles {
        ClusterHandles {
            registry: Some(Arc::new(cached.clone())),
            legacy_cached: Some(cached),
            ..Default::default()
        }
    }

    fn test_node(
        id: &str,
        status: rinfra_core::cluster::NodeStatus,
    ) -> rinfra_core::cluster::NodeInfo {
        rinfra_core::cluster::NodeInfo {
            id: id.to_string(),
            role: rinfra_core::cluster::NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            status,
            last_seen_unix_ms: 0,
        }
    }
}
