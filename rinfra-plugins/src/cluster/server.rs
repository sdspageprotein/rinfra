use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rinfra_core::cluster::{
    now_unix_ms, ClusterMessage, Endpoint, NodeInfo, NodeRegistry, NodeRole, NodeStatus,
    ServiceRegistrar,
};
use rinfra_core::error::{AppError, ErrorCode};
use tokio::net::TcpListener;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn, Instrument};

use super::codec::ClusterCodec;
use super::registry::ConnectedRegistry;

/// TCP gateway for the cluster protocol.
///
/// Holds the registry as trait objects so the same frame handling serves both
/// discovery backends. In etcd mode this is what keeps the language SDKs
/// unchanged: they still speak to a main node, which writes through to etcd on
/// their behalf.
pub struct ClusterServer {
    registrar: Arc<dyn ServiceRegistrar>,
    nodes: Arc<dyn NodeRegistry>,
    token: String,
    ping_interval: Duration,
}

impl ClusterServer {
    /// Server over the embedded registry, which is both registrar and read side.
    pub fn new(
        registry: Arc<ConnectedRegistry>,
        token: String,
        ping_interval_secs: u64,
    ) -> Self {
        Self::with_registrar(registry.clone(), registry, token, ping_interval_secs)
    }

    /// Server over any backend's write and read sides.
    ///
    /// The two handles are passed separately because they need not be the same
    /// object: a backend may well have an authoritative writer and a cheaper
    /// read-only view.
    pub fn with_registrar(
        registrar: Arc<dyn ServiceRegistrar>,
        nodes: Arc<dyn NodeRegistry>,
        token: String,
        ping_interval_secs: u64,
    ) -> Self {
        Self {
            registrar,
            nodes,
            token,
            ping_interval: Duration::from_secs(ping_interval_secs),
        }
    }

    pub async fn run(self, addr: &str, shutdown: CancellationToken) -> Result<(), AppError> {
        let listener = TcpListener::bind(addr).await.map_err(|e| {
            AppError::new(ErrorCode::Internal, format!("cluster bind failed: {e}"))
        })?;
        info!(addr = %addr, "cluster TCP server listening");

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    info!("cluster server shutting down");
                    break;
                }
                result = listener.accept() => {
                    match result {
                        Ok((stream, peer)) => {
                            let registrar = self.registrar.clone();
                            let nodes = self.nodes.clone();
                            let token = self.token.clone();
                            let ping_interval = self.ping_interval;
                            let cancel = shutdown.clone();
                            tokio::spawn(
                                handle_connection(
                                    stream, peer, registrar, nodes, token, ping_interval, cancel,
                                )
                            );
                        }
                        Err(e) => {
                            error!(error = %e, "accept failed");
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    peer: std::net::SocketAddr,
    registrar: Arc<dyn ServiceRegistrar>,
    nodes: Arc<dyn NodeRegistry>,
    expected_token: String,
    ping_interval: Duration,
    shutdown: CancellationToken,
) {
    let conn_span = tracing::info_span!(
        "cluster.connection",
        peer = %peer,
        // Declared up front so the `record` call below is not silently dropped:
        // tracing ignores fields that were not declared at span creation.
        node_id = tracing::field::Empty,
        otel.kind = "server",
    );

    async {
        let mut framed = Framed::new(stream, ClusterCodec::new());

        let reg_info = match handle_register(&mut framed, &expected_token).await {
            Some(r) => r,
            None => {
                warn!("connection rejected during registration");
                return;
            }
        };

        tracing::Span::current().record("node_id", reg_info.node_id.as_str());

        let node = NodeInfo {
            id: reg_info.node_id.clone(),
            role: reg_info.role,
            endpoints: reg_info.endpoints,
            metadata: reg_info.metadata,
            status: NodeStatus::Online,
            last_seen_unix_ms: now_unix_ms(),
        };

        // The success ack waits for the write to land. Acking first would tell an
        // SDK client it is registered while an etcd write was still failing, and
        // it would then wait forever for peers that cannot see it.
        let handle = match registrar.register(&node).await {
            Ok(handle) => {
                let _ = framed
                    .send(ClusterMessage::RegisterAck {
                        success: true,
                        error: None,
                    })
                    .await;
                handle
            }
            Err(e) => {
                warn!(
                    node_id = %node.id,
                    error_code = %e.code,
                    error = %e.message,
                    "registration rejected by the discovery backend"
                );
                let _ = framed
                    .send(ClusterMessage::RegisterAck {
                        success: false,
                        error: Some(e.code.as_str().to_string()),
                    })
                    .await;
                return;
            }
        };

        let node_id = reg_info.node_id;

        info!(node_id = %node_id, "node connected");

        let mut ping_timer = tokio::time::interval(ping_interval);
        ping_timer.tick().await;
        let mut missed_pongs: u32 = 0;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.cancelled() => {
                    break;
                }

                _ = ping_timer.tick() => {
                    if missed_pongs >= 3 {
                        warn!(node_id = %node_id, "ping timeout, disconnecting");
                        break;
                    }
                    if framed.send(ClusterMessage::Ping).await.is_err() {
                        break;
                    }
                    missed_pongs += 1;
                }

                frame = framed.next() => {
                    match frame {
                        Some(Ok(msg)) => {
                            match msg {
                                ClusterMessage::Pong => {
                                    missed_pongs = 0;
                                    if let Err(e) = registrar.keep_alive(&handle).await {
                                        warn!(
                                            node_id = %node_id,
                                            error_code = %e.code,
                                            error = %e.message,
                                            "liveness refresh failed for a connected node"
                                        );
                                    }
                                }
                                ClusterMessage::UpdateStatus {
                                    node_id: target,
                                    status,
                                    trace_context,
                                } => {
                                    let span = crate::telemetry::extract_trace_context_span(
                                        &trace_context, "update_status",
                                    );
                                    async {
                                        let ack = match registrar
                                            .set_node_status(&target, status)
                                            .await
                                        {
                                            Ok(()) => ClusterMessage::UpdateStatusAck {
                                                success: true,
                                                error: None,
                                            },
                                            Err(e) => {
                                                warn!(
                                                    node_id = %target,
                                                    status = status.as_str(),
                                                    error = %e,
                                                    "status update rejected"
                                                );
                                                ClusterMessage::UpdateStatusAck {
                                                    success: false,
                                                    error: Some(e.code.as_str().to_string()),
                                                }
                                            }
                                        };
                                        let _ = framed.send(ack).await;
                                    }
                                    .instrument(span)
                                    .await;
                                }
                                ClusterMessage::Deregister { trace_context, .. } => {
                                    let span = crate::telemetry::extract_trace_context_span(
                                        &trace_context, "deregister",
                                    );
                                    async {
                                        info!(node_id = %node_id, "node deregistered");
                                        if let Err(e) = registrar.deregister(&node_id).await {
                                            warn!(
                                                node_id = %node_id,
                                                error_code = %e.code,
                                                error = %e.message,
                                                "deregistration failed"
                                            );
                                        }
                                    }
                                    .instrument(span)
                                    .await;
                                    return;
                                }
                                ClusterMessage::Ping => {
                                    let _ = framed.send(ClusterMessage::Pong).await;
                                }
                                ClusterMessage::ListNodes => {
                                    let nodes = nodes.list_nodes().await.unwrap_or_default();
                                    let _ = framed.send(ClusterMessage::NodeList { nodes }).await;
                                }
                                _ => {}
                            }
                        }
                        Some(Err(e)) => {
                            warn!(node_id = %node_id, error = %e, "read error");
                            break;
                        }
                        None => {
                            break;
                        }
                    }
                }
            }
        }

        // What a lost connection means is the backend's decision: the embedded
        // registry keeps the entry as `Offline` with a TTL, while etcd revokes the
        // lease this connection was holding.
        if let Err(e) = registrar.on_connection_lost(&node_id).await {
            warn!(
                node_id = %node_id,
                error_code = %e.code,
                error = %e.message,
                "failed to record a lost connection"
            );
        }
        info!(node_id = %node_id, "node disconnected");
    }
    .instrument(conn_span)
    .await;
}

struct RegisterInfo {
    node_id: String,
    role: NodeRole,
    endpoints: Vec<Endpoint>,
    metadata: std::collections::HashMap<String, String>,
}

/// Reads and authenticates the opening `Register` frame.
///
/// Only the rejection ack is sent here; the success ack is the caller's, which
/// sends it once the registration has actually been written.
async fn handle_register(
    framed: &mut Framed<tokio::net::TcpStream, ClusterCodec>,
    expected_token: &str,
) -> Option<RegisterInfo> {
    let timeout = tokio::time::timeout(Duration::from_secs(5), framed.next()).await;

    let msg = match timeout {
        Ok(Some(Ok(msg))) => msg,
        _ => return None,
    };

    match msg {
        ClusterMessage::Register {
            node_id,
            token,
            endpoints,
            metadata,
            role,
            trace_context,
        } => {
            let span = crate::telemetry::extract_trace_context_span(
                &trace_context, "register",
            );

            async {
                if !expected_token.is_empty() && token != expected_token {
                    warn!(node_id = %node_id, "auth failed");
                    let _ = framed
                        .send(ClusterMessage::RegisterAck {
                            success: false,
                            error: Some("invalid token".to_string()),
                        })
                        .await;
                    return None;
                }
                Some(RegisterInfo { node_id, role, endpoints, metadata })
            }
            .instrument(span)
            .await
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::DiscoveryFilter;
    use std::collections::HashMap;

    fn node(id: &str) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            status: NodeStatus::Online,
            last_seen_unix_ms: 0,
        }
    }

    #[tokio::test]
    async fn test_connected_registry_register_via_registrar_trait_adds_node() {
        let registry: Arc<dyn ServiceRegistrar> = Arc::new(ConnectedRegistry::new(60));

        let handle = registry.register(&node("w1")).await.unwrap();

        assert_eq!(handle.node_id, "w1");
        assert_eq!(
            handle.liveness_token, 0,
            "the embedded backend has no token-based liveness primitive"
        );
    }

    #[tokio::test]
    async fn test_connected_registry_keep_alive_refreshes_last_seen() {
        let registry = Arc::new(ConnectedRegistry::new(60));
        let registrar: Arc<dyn ServiceRegistrar> = registry.clone();
        let handle = registrar.register(&node("w1")).await.unwrap();
        let before = registry.get_node("w1").await.unwrap().unwrap().last_seen_unix_ms;

        tokio::time::sleep(Duration::from_millis(5)).await;
        registrar.keep_alive(&handle).await.unwrap();

        let after = registry.get_node("w1").await.unwrap().unwrap().last_seen_unix_ms;
        assert!(after >= before);
    }

    #[tokio::test]
    async fn test_connected_registry_on_connection_lost_keeps_node_as_offline() {
        let registry = Arc::new(ConnectedRegistry::new(60));
        let registrar: Arc<dyn ServiceRegistrar> = registry.clone();
        registrar.register(&node("w1")).await.unwrap();

        registrar.on_connection_lost("w1").await.unwrap();

        // Pre-existing behaviour: still listed, but no longer discoverable.
        let listed = registry.get_node("w1").await.unwrap().unwrap();
        assert_eq!(listed.status, NodeStatus::Offline);
        assert!(registry
            .discover(&DiscoveryFilter::default())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn test_connected_registry_deregister_removes_node_outright() {
        let registry = Arc::new(ConnectedRegistry::new(60));
        let registrar: Arc<dyn ServiceRegistrar> = registry.clone();
        registrar.register(&node("w1")).await.unwrap();

        registrar.deregister("w1").await.unwrap();

        assert!(registry.get_node("w1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_cluster_server_list_nodes_reads_from_registry_trait() {
        let registry = Arc::new(ConnectedRegistry::new(60));
        // Qualified because `ConnectedRegistry` also has an inherent `register`
        // with the old positional signature, which would win method resolution.
        ServiceRegistrar::register(&*registry, &node("w1"))
            .await
            .unwrap();
        let server = ClusterServer::new(registry.clone(), "tok".to_string(), 60);

        // The server answers `ListNodes` from this handle, so what it holds must
        // be the same view the registry exposes.
        let nodes = server.nodes.list_nodes().await.unwrap();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].id, "w1");
    }

    #[tokio::test]
    async fn test_cluster_server_with_registrar_accepts_split_read_and_write_sides() {
        let writer = Arc::new(ConnectedRegistry::new(60));
        let reader = Arc::new(ConnectedRegistry::new(60));
        ServiceRegistrar::register(&*writer, &node("only-in-writer"))
            .await
            .unwrap();

        let server =
            ClusterServer::with_registrar(writer, reader, "tok".to_string(), 60);

        assert!(
            server.nodes.list_nodes().await.unwrap().is_empty(),
            "reads must come from the read side, not the writer"
        );
    }
}
