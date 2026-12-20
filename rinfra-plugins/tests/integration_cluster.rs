#![cfg(feature = "cluster")]
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rinfra_core::cluster::{
    ClusterMessage, DiscoveryFilter, NodeRegistry, NodeRole, NodeStatus,
};
use rinfra_plugins::cluster::codec::ClusterCodec;
use rinfra_plugins::cluster::registry::ConnectedRegistry;
use rinfra_plugins::cluster::server::ClusterServer;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

/// Offline TTL used by the tests. Long enough that entries are never evicted
/// mid-test, so assertions observe the `Offline` state itself.
const TEST_OFFLINE_TTL_SECS: u64 = 60;

async fn start_server_on(token: &str) -> (Arc<ConnectedRegistry>, String, CancellationToken) {
    start_server_with_ttl(token, TEST_OFFLINE_TTL_SECS).await
}

async fn start_server_with_ttl(
    token: &str,
    offline_ttl_secs: u64,
) -> (Arc<ConnectedRegistry>, String, CancellationToken) {
    let registry = Arc::new(ConnectedRegistry::new(offline_ttl_secs));
    let cancel = CancellationToken::new();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);

    let server = ClusterServer::new(registry.clone(), token.to_string(), 60);
    let bind_addr = addr.clone();
    let c = cancel.clone();
    tokio::spawn(async move {
        let _ = server.run(&bind_addr, c).await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    (registry, addr, cancel)
}

async fn connect_raw(addr: &str) -> Framed<TcpStream, ClusterCodec> {
    let stream = TcpStream::connect(addr).await.unwrap();
    Framed::new(stream, ClusterCodec::new())
}

async fn register(
    framed: &mut Framed<TcpStream, ClusterCodec>,
    node_id: &str,
    token: &str,
) -> bool {
    framed
        .send(ClusterMessage::Register {
            node_id: node_id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            token: token.to_string(),
            trace_context: None,
        })
        .await
        .unwrap();

    let ack = framed.next().await.unwrap().unwrap();
    matches!(ack, ClusterMessage::RegisterAck { success: true, .. })
}

#[tokio::test]
async fn test_register_and_list() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    let nodes = registry.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].id, "w1");
    assert_eq!(nodes[0].role, NodeRole::Worker);
    assert_eq!(nodes[0].status, NodeStatus::Online);
    assert!(nodes[0].last_seen_unix_ms > 0);

    cancel.cancel();
}

#[tokio::test]
async fn test_deregister() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);
    assert_eq!(registry.list_nodes().await.unwrap().len(), 1);

    framed
        .send(ClusterMessage::Deregister {
            node_id: "w1".to_string(),
            trace_context: None,
        })
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(registry.list_nodes().await.unwrap().is_empty());

    cancel.cancel();
}

#[tokio::test]
async fn test_multiple_workers() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut f1 = connect_raw(&addr).await;
    let mut f2 = connect_raw(&addr).await;

    assert!(register(&mut f1, "w1", "").await);
    assert!(register(&mut f2, "w2", "").await);

    let nodes = registry.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 2);

    cancel.cancel();
}

#[tokio::test]
async fn test_auth_rejects_wrong_token() {
    let (_registry, addr, cancel) = start_server_on("correct-token").await;

    let mut framed = connect_raw(&addr).await;

    framed
        .send(ClusterMessage::Register {
            node_id: "bad".to_string(),
            role: NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            token: "wrong-token".to_string(),
            trace_context: None,
        })
        .await
        .unwrap();

    let ack = framed.next().await.unwrap().unwrap();
    match ack {
        ClusterMessage::RegisterAck {
            success: false,
            error,
        } => {
            assert!(error.unwrap().contains("invalid token"));
        }
        _ => panic!("expected RegisterAck with failure"),
    }

    cancel.cancel();
}

#[tokio::test]
async fn test_auth_accepts_valid_token() {
    let (registry, addr, cancel) = start_server_on("secret").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "auth-w1", "secret").await);

    let nodes = registry.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].id, "auth-w1");

    cancel.cancel();
}

#[tokio::test]
async fn test_empty_token_skips_auth() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "any-token").await);

    let nodes = registry.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 1);

    cancel.cancel();
}

#[tokio::test]
async fn test_disconnect_sets_offline() {
    let (registry, addr, cancel) = start_server_on("").await;

    {
        let mut framed = connect_raw(&addr).await;
        assert!(register(&mut framed, "w1", "").await);
        assert_eq!(
            registry.list_nodes().await.unwrap()[0].status,
            NodeStatus::Online
        );
    }

    tokio::time::sleep(Duration::from_millis(200)).await;

    let node = registry.get_node("w1").await.unwrap().unwrap();
    assert_eq!(node.status, NodeStatus::Offline);

    cancel.cancel();
}

#[tokio::test]
async fn test_disconnect_offline_node_excluded_from_discover() {
    let (registry, addr, cancel) = start_server_on("").await;

    {
        let mut framed = connect_raw(&addr).await;
        assert!(register(&mut framed, "w1", "").await);
    }

    tokio::time::sleep(Duration::from_millis(200)).await;

    // Still listed for observability, but no longer a routing candidate.
    assert_eq!(registry.list_nodes().await.unwrap().len(), 1);
    assert!(
        registry
            .discover(&DiscoveryFilter::default())
            .await
            .unwrap()
            .is_empty()
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_disconnect_with_zero_ttl_removes_node_immediately() {
    let (registry, addr, cancel) = start_server_with_ttl("", 0).await;

    {
        let mut framed = connect_raw(&addr).await;
        assert!(register(&mut framed, "w1", "").await);
        assert_eq!(registry.list_nodes().await.unwrap().len(), 1);
    }

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(registry.get_node("w1").await.unwrap().is_none());

    cancel.cancel();
}

#[tokio::test]
async fn test_reconnect_revives_offline_node_into_discover() {
    let (registry, addr, cancel) = start_server_on("").await;

    {
        let mut framed = connect_raw(&addr).await;
        assert!(register(&mut framed, "w1", "").await);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        registry.get_node("w1").await.unwrap().unwrap().status,
        NodeStatus::Offline
    );

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    let found = registry.discover(&DiscoveryFilter::default()).await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, "w1");
    assert_eq!(
        registry.list_nodes().await.unwrap().len(),
        1,
        "reconnect must reuse the entry instead of duplicating it"
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_ping_pong() {
    let (_registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    framed.send(ClusterMessage::Ping).await.unwrap();
    let resp = framed.next().await.unwrap().unwrap();
    assert!(matches!(resp, ClusterMessage::Pong));

    cancel.cancel();
}

#[tokio::test]
async fn test_update_status_draining_excluded_from_discover() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    framed
        .send(ClusterMessage::UpdateStatus {
            node_id: "w1".to_string(),
            status: NodeStatus::Draining,
            trace_context: None,
        })
        .await
        .unwrap();

    let ack = framed.next().await.unwrap().unwrap();
    match ack {
        ClusterMessage::UpdateStatusAck { success, error } => {
            assert!(success);
            assert!(error.is_none());
        }
        other => panic!("expected UpdateStatusAck, got {other:?}"),
    }

    assert_eq!(
        registry.get_node("w1").await.unwrap().unwrap().status,
        NodeStatus::Draining
    );
    assert!(
        registry
            .discover(&DiscoveryFilter::default())
            .await
            .unwrap()
            .is_empty(),
        "draining node must not be a routing candidate"
    );
    assert_eq!(
        registry.list_nodes().await.unwrap().len(),
        1,
        "draining node stays visible for observability"
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_update_status_unknown_node_returns_ack_failure() {
    let (_registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    framed
        .send(ClusterMessage::UpdateStatus {
            node_id: "ghost".to_string(),
            status: NodeStatus::Draining,
            trace_context: None,
        })
        .await
        .unwrap();

    let ack = framed.next().await.unwrap().unwrap();
    match ack {
        ClusterMessage::UpdateStatusAck { success, error } => {
            assert!(!success);
            assert_eq!(error.unwrap(), "CLUSTER_NODE_NOT_FOUND");
        }
        other => panic!("expected UpdateStatusAck, got {other:?}"),
    }

    // The connection survives a rejected status update.
    framed.send(ClusterMessage::Ping).await.unwrap();
    assert!(matches!(
        framed.next().await.unwrap().unwrap(),
        ClusterMessage::Pong
    ));

    cancel.cancel();
}

#[tokio::test]
async fn test_update_status_draining_then_deregister_removes_node() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    // Mirrors the worker shutdown sequence: announce Draining, then deregister.
    framed
        .send(ClusterMessage::UpdateStatus {
            node_id: "w1".to_string(),
            status: NodeStatus::Draining,
            trace_context: None,
        })
        .await
        .unwrap();
    let _ = framed.next().await.unwrap().unwrap();

    framed
        .send(ClusterMessage::Deregister {
            node_id: "w1".to_string(),
            trace_context: None,
        })
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        registry.get_node("w1").await.unwrap().is_none(),
        "deregister removes the entry outright, without waiting for the TTL"
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_unknown_message_variant_is_ignored_by_server() {
    let (registry, addr, cancel) = start_server_on("").await;

    let mut framed = connect_raw(&addr).await;
    assert!(register(&mut framed, "w1", "").await);

    // `UpdateStatusAck` is never sent by a worker; the server must ignore it
    // instead of dropping the connection. This is the regression guard for
    // rolling upgrades, where one side speaks a newer protocol.
    framed
        .send(ClusterMessage::UpdateStatusAck {
            success: true,
            error: None,
        })
        .await
        .unwrap();

    framed.send(ClusterMessage::ListNodes).await.unwrap();
    match framed.next().await.unwrap().unwrap() {
        ClusterMessage::NodeList { nodes } => assert_eq!(nodes.len(), 1),
        other => panic!("expected NodeList, got {other:?}"),
    }

    assert_eq!(
        registry.get_node("w1").await.unwrap().unwrap().status,
        NodeStatus::Online
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_list_nodes_returns_all_statuses_over_the_wire() {
    let (_registry, addr, cancel) = start_server_on("").await;

    let mut f1 = connect_raw(&addr).await;
    let mut f2 = connect_raw(&addr).await;
    assert!(register(&mut f1, "online", "").await);
    assert!(register(&mut f2, "draining", "").await);

    f2.send(ClusterMessage::UpdateStatus {
        node_id: "draining".to_string(),
        status: NodeStatus::Draining,
        trace_context: None,
    })
    .await
    .unwrap();
    let _ = f2.next().await.unwrap().unwrap();

    f1.send(ClusterMessage::ListNodes).await.unwrap();
    match f1.next().await.unwrap().unwrap() {
        ClusterMessage::NodeList { nodes } => {
            assert_eq!(nodes.len(), 2, "the wire carries unhealthy nodes too");
            // Filtering happens client-side in `CachedNodeList::discover()`.
            let online: Vec<_> = nodes
                .iter()
                .filter(|n| n.status == NodeStatus::Online)
                .collect();
            assert_eq!(online.len(), 1);
            assert_eq!(online[0].id, "online");
        }
        other => panic!("expected NodeList, got {other:?}"),
    }

    cancel.cancel();
}