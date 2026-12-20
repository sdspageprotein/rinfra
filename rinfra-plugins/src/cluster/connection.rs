use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use rinfra_core::cluster::{
    ClusterBackend, ClusterMessage, Endpoint, NodeInfo, NodeRegistry, NodeRole, NodeStatus,
};
use rinfra_core::config::ClusterPluginConfigs;
use rinfra_core::error::{AppError, ErrorCode};
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info, warn};

use super::codec::ClusterCodec;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ConnectionState {
    Connected = 0,
    Disconnected = 1,
    Reconnecting = 2,
}

impl From<u8> for ConnectionState {
    fn from(v: u8) -> Self {
        match v {
            0 => Self::Connected,
            1 => Self::Disconnected,
            _ => Self::Reconnecting,
        }
    }
}

#[derive(Clone)]
pub struct ConnectionHandle {
    state: Arc<AtomicU8>,
}

impl ConnectionHandle {
    pub fn state(&self) -> ConnectionState {
        self.state.load(Ordering::SeqCst).into()
    }

    pub fn is_connected(&self) -> bool {
        self.state() == ConnectionState::Connected
    }
}

/// Worker-side view of the node list synced from the main node.
///
/// Implements [`NodeRegistry`] so business code queries nodes through one API
/// regardless of whether it runs on a main or a worker node.
#[derive(Clone, Default)]
pub struct CachedNodeList {
    nodes: Arc<RwLock<Vec<NodeInfo>>>,
}

impl CachedNodeList {
    pub fn new() -> Self {
        Self::default()
    }

    /// Wraps an already-shared node list, so several views observe one state.
    pub fn from_shared(nodes: Arc<RwLock<Vec<NodeInfo>>>) -> Self {
        Self { nodes }
    }

    /// Returns the underlying shared handle.
    pub fn shared(&self) -> Arc<RwLock<Vec<NodeInfo>>> {
        self.nodes.clone()
    }

    /// Replaces the cached list with a freshly synced snapshot.
    pub async fn replace(&self, nodes: Vec<NodeInfo>) {
        *self.nodes.write().await = nodes;
    }
}

#[async_trait::async_trait]
impl NodeRegistry for CachedNodeList {
    async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError> {
        Ok(self
            .nodes
            .read()
            .await
            .iter()
            .find(|n| n.id == node_id)
            .cloned())
    }

    async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError> {
        Ok(self.nodes.read().await.clone())
    }

    // discover() / discover_endpoints() inherit the trait defaults, which keeps
    // worker-side filtering semantics identical to the main side.
}

/// Ticks `timer`, or never resolves when there is no timer.
///
/// `select!` requires a future in every branch, so a disabled branch needs a
/// future that never completes; a dummy long-period interval would eventually
/// fire and send a frame the etcd backend must not send.
async fn tick_or_never(timer: Option<&mut tokio::time::Interval>) {
    match timer {
        Some(timer) => {
            timer.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

pub struct ClusterConnection {
    node_id: String,
    main_address: String,
    token: String,
    endpoints: Vec<Endpoint>,
    metadata: HashMap<String, String>,
    ping_interval: Duration,
    drain_wait: Duration,
    cached: CachedNodeList,
    /// How often to pull the node list over the protocol connection, or `None`
    /// when something else keeps the local view fresh.
    ///
    /// `None` under the etcd backend, where the worker's view comes from a
    /// prefix watch. A worker in that mode does not open this connection at all,
    /// so this is defence in depth: if it ever did, polling would overwrite a
    /// watch-maintained view with the main node's, reintroducing the very
    /// dependency the etcd backend removes.
    node_list_poll: Option<Duration>,
}

/// Poll period for the embedded backend's worker-side node list sync.
const NODE_LIST_POLL_INTERVAL: Duration = Duration::from_secs(5);

impl ClusterConnection {
    pub fn new(
        config: &ClusterPluginConfigs,
        endpoints: Vec<Endpoint>,
        metadata: HashMap<String, String>,
    ) -> Self {
        let node_id = if config.node_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            config.node_id.clone()
        };

        // An unparseable value degrades to polling rather than failing here:
        // `backend` is validated during runtime assembly, which is where a bad
        // value must be reported, and duplicating that error in a constructor
        // that cannot return one would only hide it.
        let node_list_poll = match ClusterBackend::parse(&config.backend) {
            Ok(ClusterBackend::Etcd) => None,
            _ => Some(NODE_LIST_POLL_INTERVAL),
        };

        Self {
            node_id,
            main_address: config.main_address.clone(),
            token: config.cluster_token.clone(),
            endpoints,
            metadata,
            ping_interval: Duration::from_secs(config.ping_interval_secs),
            drain_wait: Duration::from_secs(config.drain_wait_secs),
            cached: CachedNodeList::new(),
            node_list_poll,
        }
    }

    pub fn node_list(&self) -> Arc<RwLock<Vec<NodeInfo>>> {
        self.cached.shared()
    }

    /// Node list as a [`NodeRegistry`] handle, for registration into `AppState`.
    pub fn cached_nodes(&self) -> CachedNodeList {
        self.cached.clone()
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// First-time connect + register. Fails fast if Main is unreachable.
    pub async fn connect_once(&self) -> Result<(), AppError> {
        let mut framed = self.tcp_connect().await?;
        self.do_register(&mut framed).await?;
        Ok(())
    }

    /// Register once and hand the live session to the runtime for supervised
    /// reconnects and graceful deregistration.
    #[cfg(feature = "runtime")]
    pub(crate) async fn connect_managed(
        self,
        shutdown: CancellationToken,
    ) -> Result<impl Future<Output = Result<(), AppError>> + Send + 'static, AppError> {
        let mut framed = self.tcp_connect().await?;
        self.do_register(&mut framed).await?;
        Ok(async move {
            if self.message_loop(&mut framed, &shutdown).await {
                drop(framed);
                let state = Arc::new(AtomicU8::new(ConnectionState::Disconnected as u8));
                self.run_loop(state, shutdown).await;
            }
            Ok(())
        })
    }

    /// Spawn background task: maintain connection, auto-reconnect on disconnect.
    pub fn spawn_background(self, shutdown: CancellationToken) -> ConnectionHandle {
        let state = Arc::new(AtomicU8::new(ConnectionState::Disconnected as u8));
        let handle = ConnectionHandle {
            state: state.clone(),
        };
        let span = tracing::info_span!(
            "cluster.worker",
            node_id = %self.node_id,
            main = %self.main_address,
        );
        tokio::spawn(
            async move {
                self.run_loop(state.clone(), shutdown).await;
                state.store(ConnectionState::Disconnected as u8, Ordering::SeqCst);
            }
            .instrument(span),
        );
        handle
    }

    async fn run_loop(self, state: Arc<AtomicU8>, shutdown: CancellationToken) {
        let mut backoff = Duration::from_secs(3);
        let max_backoff = Duration::from_secs(30);

        loop {
            let connect = async {
                let mut framed = self.tcp_connect().await?;
                self.do_register(&mut framed).await?;
                Ok::<_, AppError>(framed)
            };
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                result = connect => result,
            };
            let mut framed = match result {
                Ok(framed) => framed,
                Err(e) => {
                    warn!(error = %e, "connection to main failed");
                    state.store(ConnectionState::Reconnecting as u8, Ordering::SeqCst);
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(max_backoff);
                    continue;
                }
            };

            state.store(ConnectionState::Connected as u8, Ordering::SeqCst);
            backoff = Duration::from_secs(3);
            info!(main = %self.main_address, "connected to main");

            if !self.message_loop(&mut framed, &shutdown).await {
                return; // shutdown requested
            }

            warn!("disconnected from main, reconnecting");
            state.store(ConnectionState::Reconnecting as u8, Ordering::SeqCst);
        }
    }

    /// Returns `true` if disconnected (should reconnect), `false` if shutdown.
    async fn message_loop(
        &self,
        framed: &mut Framed<TcpStream, ClusterCodec>,
        shutdown: &CancellationToken,
    ) -> bool {
        let mut ping_timer = tokio::time::interval(self.ping_interval);
        ping_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_timer.tick().await;
        let mut missed = 0;
        // The first tick is immediate, including after a reconnect.
        let mut sync_timer = self.node_list_poll.map(tokio::time::interval);

        loop {
            tokio::select! {
                biased;

                _ = shutdown.cancelled() => {
                    self.graceful_shutdown(framed).await;
                    return false;
                }

                _ = ping_timer.tick() => {
                    if missed >= 3 {
                        warn!("main stopped responding, reconnecting");
                        return true;
                    }
                    if framed.send(ClusterMessage::Ping).await.is_err() {
                        return true;
                    }
                    missed += 1;
                }

                _ = tick_or_never(sync_timer.as_mut()) => {
                    if framed.send(ClusterMessage::ListNodes).await.is_err() {
                        return true;
                    }
                }

                frame = framed.next() => {
                    match frame {
                        Some(Ok(ClusterMessage::Ping)) => {
                            missed = 0;
                            if framed.send(ClusterMessage::Pong).await.is_err() {
                                return true;
                            }
                        }
                        Some(Ok(ClusterMessage::Pong)) => missed = 0,
                        Some(Ok(ClusterMessage::NodeList { nodes })) => {
                            missed = 0;
                            self.cached.replace(nodes).await;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            warn!(error = %e, "read error from main");
                            return true;
                        }
                        None => return true,
                    }
                }
            }
        }
    }

    /// Shutdown sequence: announce `Draining` so main drops this node from
    /// `discover()` immediately, wait for in-flight requests to drain, then
    /// deregister.
    ///
    /// With `drain_wait == 0` both the announcement and the wait are skipped,
    /// for deployments that prioritise shutdown latency over draining.
    async fn graceful_shutdown(&self, framed: &mut Framed<TcpStream, ClusterCodec>) {
        let started = Instant::now();

        if !self.drain_wait.is_zero() {
            let trace_ctx = crate::telemetry::inject_trace_context();
            if let Err(e) = framed
                .send(ClusterMessage::UpdateStatus {
                    node_id: self.node_id.clone(),
                    status: NodeStatus::Draining,
                    trace_context: trace_ctx,
                })
                .await
            {
                // Deliberately not retried: main-side missed-pong detection plus
                // TTL eviction already covers this, and blocking here would only
                // delay shutdown.
                warn!(
                    node_id = %self.node_id,
                    error = %e,
                    "failed to announce draining, falling back to main-side liveness detection"
                );
            }

            // The ack is intentionally not awaited: peers that predate
            // `UpdateStatus` never reply, which would stall shutdown until timeout.
            tokio::time::sleep(self.drain_wait).await;
        }

        let trace_ctx = crate::telemetry::inject_trace_context();
        let _ = framed
            .send(ClusterMessage::Deregister {
                node_id: self.node_id.clone(),
                trace_context: trace_ctx,
            })
            .await;

        info!(
            node_id = %self.node_id,
            drain_wait_secs = self.drain_wait.as_secs(),
            actual_drain_ms = started.elapsed().as_millis() as u64,
            "worker deregistered after draining"
        );
    }

    async fn tcp_connect(&self) -> Result<Framed<TcpStream, ClusterCodec>, AppError> {
        let stream = TcpStream::connect(&self.main_address).await.map_err(|e| {
            AppError::new(
                ErrorCode::ClusterMainUnreachable,
                format!("tcp connect to {} failed: {e}", self.main_address),
            )
        })?;
        Ok(Framed::new(stream, ClusterCodec::for_client()))
    }

    async fn do_register(
        &self,
        framed: &mut Framed<TcpStream, ClusterCodec>,
    ) -> Result<(), AppError> {
        let span = tracing::info_span!(
            "cluster.register",
            node_id = %self.node_id,
            otel.kind = "client",
        );

        async {
            let trace_ctx = crate::telemetry::inject_trace_context();

            framed
                .send(ClusterMessage::Register {
                    node_id: self.node_id.clone(),
                    role: NodeRole::Worker,
                    endpoints: self.endpoints.clone(),
                    metadata: self.metadata.clone(),
                    token: self.token.clone(),
                    trace_context: trace_ctx,
                })
                .await
                .map_err(|e| {
                    AppError::new(
                        ErrorCode::ClusterRegisterFailed,
                        format!("send register: {e}"),
                    )
                })?;

            let ack = tokio::time::timeout(Duration::from_secs(5), framed.next())
                .await
                .map_err(|_| {
                    AppError::new(ErrorCode::ClusterRegisterFailed, "register ack timeout")
                })?
                .ok_or_else(|| {
                    AppError::new(
                        ErrorCode::ClusterRegisterFailed,
                        "connection closed before ack",
                    )
                })?
                .map_err(|e| {
                    AppError::new(ErrorCode::ClusterRegisterFailed, format!("read ack: {e}"))
                })?;

            match ack {
                ClusterMessage::RegisterAck { success: true, .. } => Ok(()),
                ClusterMessage::RegisterAck {
                    success: false,
                    error,
                    ..
                } => Err(AppError::new(
                    ErrorCode::ClusterAuthFailed,
                    error.unwrap_or_else(|| "register rejected".to_string()),
                )),
                _ => Err(AppError::new(
                    ErrorCode::ClusterRegisterFailed,
                    "unexpected response",
                )),
            }
        }
        .instrument(span)
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::DiscoveryFilter;

    fn node(id: &str, status: NodeStatus) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![Endpoint {
                protocol: "http".into(),
                address: "10.0.0.1:8081".into(),
            }],
            metadata: HashMap::new(),
            status,
            last_seen_unix_ms: 0,
        }
    }

    #[tokio::test]
    async fn silent_gateway_is_replaced_without_waiting_for_tcp_to_close() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ClusterPluginConfigs {
            main_address: listener.local_addr().unwrap().to_string(),
            drain_wait_secs: 0,
            ..Default::default()
        };
        let mut conn = ClusterConnection::new(&config, vec![], HashMap::new());
        conn.ping_interval = Duration::from_millis(40);
        let cached = conn.cached_nodes();
        let shutdown = CancellationToken::new();
        let state = conn.spawn_background(shutdown.clone());
        let register = || async {
            let (socket, _) = listener.accept().await.unwrap();
            let mut peer = Framed::new(socket, ClusterCodec::new());
            assert!(matches!(
                peer.next().await,
                Some(Ok(ClusterMessage::Register { .. }))
            ));
            peer.send(ClusterMessage::RegisterAck {
                success: true,
                error: None,
            })
            .await
            .unwrap();
            peer
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            let _silent_peer = register().await;
            let mut replacement = register().await;
            replacement
                .send(ClusterMessage::NodeList {
                    nodes: vec![node("recovered", NodeStatus::Online)],
                })
                .await
                .unwrap();
            while cached.get_node("recovered").await.unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(state.is_connected());
            shutdown.cancel();
            while state.is_connected() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn large_node_lists_reach_workers_as_one_snapshot() {
        use crate::cluster::{ClusterServer, ConnectedRegistry};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ClusterPluginConfigs {
            main_address: listener.local_addr().unwrap().to_string(),
            drain_wait_secs: 0,
            ..Default::default()
        };
        let registry = Arc::new(ConnectedRegistry::new(5));
        for id in ["left", "right"] {
            let metadata = HashMap::from([("info".to_owned(), "a".repeat(36 * 1024))]);
            registry
                .register(id.to_owned(), NodeRole::Worker, vec![], metadata)
                .await;
        }
        let server = ClusterServer::new(registry, config.cluster_token.clone(), 5);
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let main = tokio::spawn(async move { server.serve(listener, cancel).await });
        let mut conn = ClusterConnection::new(&config, vec![], HashMap::new());
        conn.node_list_poll = Some(Duration::from_millis(50));
        let cached = conn.cached_nodes();
        conn.spawn_background(stop.clone());
        tokio::time::timeout(Duration::from_secs(2), async {
            while cached.list_nodes().await.unwrap().len() != 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        for id in ["left", "right"] {
            let node = cached.get_node(id).await.unwrap().unwrap();
            assert_eq!(node.metadata["info"].len(), 36 * 1024);
        }
        stop.cancel();
        main.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_cached_node_list_list_nodes_returns_all_statuses() {
        let cached = CachedNodeList::new();
        cached
            .replace(vec![
                node("online", NodeStatus::Online),
                node("offline", NodeStatus::Offline),
                node("draining", NodeStatus::Draining),
            ])
            .await;

        let nodes = cached.list_nodes().await.unwrap();
        assert_eq!(nodes.len(), 3);
    }

    #[tokio::test]
    async fn test_cached_node_list_discover_returns_online_only() {
        let cached = CachedNodeList::new();
        cached
            .replace(vec![
                node("online", NodeStatus::Online),
                node("offline", NodeStatus::Offline),
                node("draining", NodeStatus::Draining),
            ])
            .await;

        let found = cached.discover(&DiscoveryFilter::default()).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "online");
    }

    #[tokio::test]
    async fn test_cached_node_list_get_node_finds_by_id() {
        let cached = CachedNodeList::new();
        cached.replace(vec![node("w1", NodeStatus::Online)]).await;

        assert_eq!(cached.get_node("w1").await.unwrap().unwrap().id, "w1");
        assert!(cached.get_node("ghost").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_cached_node_list_shared_handle_observes_same_state() {
        let cached = CachedNodeList::new();
        let shared = cached.shared();
        cached.replace(vec![node("w1", NodeStatus::Online)]).await;

        // The legacy `ClusterNodeList` wrapper reads through this handle.
        assert_eq!(shared.read().await.len(), 1);

        let view = CachedNodeList::from_shared(shared);
        assert_eq!(view.list_nodes().await.unwrap().len(), 1);
    }

    #[test]
    fn test_connection_reads_drain_wait_from_config() {
        let config = ClusterPluginConfigs {
            node_id: "w1".into(),
            drain_wait_secs: 7,
            ..Default::default()
        };

        let conn = ClusterConnection::new(&config, vec![], HashMap::new());
        assert_eq!(conn.drain_wait, Duration::from_secs(7));
        assert_eq!(conn.node_id(), "w1");
    }

    #[test]
    fn test_connection_generates_node_id_when_unset() {
        let config = ClusterPluginConfigs::default();
        let conn = ClusterConnection::new(&config, vec![], HashMap::new());
        assert!(!conn.node_id().is_empty());
    }

    #[test]
    fn test_connection_embedded_backend_enables_node_list_poll() {
        let config = ClusterPluginConfigs::default();

        let conn = ClusterConnection::new(&config, vec![], HashMap::new());

        assert_eq!(
            conn.node_list_poll,
            Some(NODE_LIST_POLL_INTERVAL),
            "the embedded backend has no push channel, so the worker must poll"
        );
    }

    #[test]
    fn test_connection_etcd_backend_disables_node_list_poll() {
        let config = ClusterPluginConfigs {
            backend: "etcd".into(),
            ..Default::default()
        };

        let conn = ClusterConnection::new(&config, vec![], HashMap::new());

        assert!(
            conn.node_list_poll.is_none(),
            "under etcd the watch keeps the view fresh; polling main would undo that"
        );
    }

    #[tokio::test]
    async fn test_tick_or_never_without_timer_never_resolves() {
        let elapsed = tokio::time::timeout(Duration::from_millis(30), tick_or_never(None)).await;

        assert!(elapsed.is_err(), "a disabled poll branch must never fire");
    }

    #[tokio::test]
    async fn test_tick_or_never_with_timer_resolves() {
        let mut timer = tokio::time::interval(Duration::from_millis(5));
        // First tick is immediate, mirroring how `message_loop` primes it.
        timer.tick().await;

        let ticked =
            tokio::time::timeout(Duration::from_secs(1), tick_or_never(Some(&mut timer))).await;

        assert!(ticked.is_ok());
    }
}
