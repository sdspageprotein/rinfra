//! etcd-backed discovery against a real etcd instance.
//!
//! Every test here needs a reachable etcd, so the whole file is opt-in through
//! `RINFRA_ETCD_ENDPOINTS`. Skipping is printed rather than silent, because a
//! suite that quietly verifies nothing is worse than one that says it did not
//! run. The in-memory stub in `cluster::etcd`'s unit tests covers the same
//! sequences without a server; these tests exist to check the parts a stub
//! cannot: real leases, real watch delivery and real expiry.
//!
//! ```powershell
//! $env:RINFRA_ETCD_ENDPOINTS = "http://127.0.0.1:2379"
//! cargo test -p rinfra-plugins --features cluster-etcd --test integration_cluster_etcd
//! ```

#![cfg(feature = "cluster-etcd")]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use rinfra_core::cluster::{
    ClusterMessage, DiscoveryFilter, Endpoint, NodeInfo, NodeRegistry, NodeRole, NodeStatus,
    NodeStatusWriter, ServiceRegistrar,
};
use rinfra_core::config::EtcdClusterConfig;
use rinfra_plugins::cluster::codec::ClusterCodec;
use rinfra_plugins::cluster::server::ClusterServer;
use rinfra_plugins::cluster::EtcdRegistry;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

/// Endpoints from the environment, or `None` with a printed reason.
fn endpoints() -> Option<Vec<String>> {
    match std::env::var("RINFRA_ETCD_ENDPOINTS") {
        Ok(raw) if !raw.trim().is_empty() => Some(
            raw.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
        ),
        _ => {
            println!(
                "skipping etcd integration test: RINFRA_ETCD_ENDPOINTS is not set \
                 (e.g. http://127.0.0.1:2379)"
            );
            None
        }
    }
}

/// A namespace unique to one test, so concurrently running tests cannot evict or
/// observe each other's nodes.
fn unique_namespace(tag: &str) -> String {
    format!("/rinfra-it/{tag}/{}", uuid::Uuid::new_v4())
}

fn config(namespace: &str, lease_ttl_secs: i64, endpoints: Vec<String>) -> EtcdClusterConfig {
    EtcdClusterConfig {
        endpoints,
        namespace: namespace.to_string(),
        lease_ttl_secs,
        connect_timeout_secs: 5,
        ..Default::default()
    }
}

fn node(id: &str, port: u16) -> NodeInfo {
    NodeInfo {
        id: id.to_string(),
        role: NodeRole::Worker,
        endpoints: vec![Endpoint {
            protocol: "http".to_string(),
            address: format!("127.0.0.1:{port}"),
        }],
        metadata: HashMap::new(),
        status: NodeStatus::Online,
        last_seen_unix_ms: 0,
    }
}

/// Polls `check` until it returns `true` or `timeout` elapses.
///
/// Polling rather than a fixed sleep keeps the assertion about the outcome
/// instead of about how fast etcd happened to be.
async fn wait_until<F, Fut>(timeout: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if check().await {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Full lifecycle as seen from a second process: appear, drain, disappear.
#[tokio::test]
async fn test_etcd_peer_observes_registration_draining_and_revoke() {
    let Some(eps) = endpoints() else { return };
    let namespace = unique_namespace("lifecycle");
    let cancel = CancellationToken::new();

    let writer = EtcdRegistry::connect(&config(&namespace, 15, eps.clone()))
        .await
        .expect("connect writer");
    writer.clone().spawn_background(cancel.clone());

    // A separate registry stands in for another process: it learns about nodes
    // only through its own watch, never through the writer's memory.
    let peer = EtcdRegistry::connect(&config(&namespace, 15, eps))
        .await
        .expect("connect peer");
    peer.clone().spawn_background(cancel.clone());

    ServiceRegistrar::register(writer.as_ref(), &node("w1", 8081))
        .await
        .expect("register w1");

    assert!(
        wait_until(Duration::from_secs(5), || {
            let peer = peer.clone();
            async move { peer.get_node("w1").await.unwrap().is_some() }
        })
        .await,
        "the peer's watch must deliver the new node"
    );

    peer.set_node_status("w1", NodeStatus::Draining)
        .await
        .expect("mark draining");

    assert!(
        wait_until(Duration::from_secs(5), || {
            let writer = writer.clone();
            async move {
                writer
                    .get_node("w1")
                    .await
                    .unwrap()
                    .is_some_and(|n| n.status == NodeStatus::Draining)
            }
        })
        .await,
        "a status change written by one node must reach the other"
    );

    // Draining is the point of the state: gone from routing, still visible to an
    // operator.
    assert!(writer
        .discover(&DiscoveryFilter::default())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(writer.list_nodes().await.unwrap().len(), 1);

    writer.revoke_all().await;

    assert!(
        wait_until(Duration::from_secs(5), || {
            let peer = peer.clone();
            async move { peer.get_node("w1").await.unwrap().is_none() }
        })
        .await,
        "revoking the lease must remove the entry everywhere"
    );

    cancel.cancel();
}

/// Two main-role gateways over the same keyspace must answer `ListNodes`
/// identically — the property the embedded backend cannot provide, since there
/// each main node owns a private registry.
#[tokio::test]
async fn test_two_main_gateways_return_the_same_node_set() {
    let Some(eps) = endpoints() else { return };
    let namespace = unique_namespace("two-mains");
    let cancel = CancellationToken::new();

    let mut addrs = Vec::new();
    let mut registries = Vec::new();
    for _ in 0..2 {
        let registry = EtcdRegistry::connect(&config(&namespace, 15, eps.clone()))
            .await
            .expect("connect gateway");
        registry.clone().spawn_background(cancel.clone());

        // Bind then release to obtain a free port, matching the other cluster
        // integration tests.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);

        let server = ClusterServer::with_registrar(
            registry.clone(),
            registry.clone(),
            "tok".to_string(),
            60,
        );
        let bind = addr.clone();
        let c = cancel.clone();
        tokio::spawn(async move {
            let _ = server.run(&bind, c).await;
        });

        addrs.push(addr);
        registries.push(registry);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Register through the first gateway exactly as an SDK client would.
    let mut client = Framed::new(
        TcpStream::connect(&addrs[0]).await.unwrap(),
        ClusterCodec::new(),
    );
    client
        .send(ClusterMessage::Register {
            node_id: "sdk-1".to_string(),
            token: "tok".to_string(),
            endpoints: vec![Endpoint {
                protocol: "http".to_string(),
                address: "127.0.0.1:9301".to_string(),
            }],
            metadata: HashMap::new(),
            role: NodeRole::Worker,
            trace_context: None,
        })
        .await
        .unwrap();
    let ack = client.next().await.unwrap().unwrap();
    assert!(
        matches!(ack, ClusterMessage::RegisterAck { success: true, .. }),
        "the gateway must ack a write-through registration, got {ack:?}"
    );

    // Both gateways must converge on the same view, including the one that never
    // saw the registration itself.
    assert!(
        wait_until(Duration::from_secs(5), || {
            let peer = registries[1].clone();
            async move {
                peer.get_node("sdk-1")
                    .await
                    .unwrap()
                    .is_some()
            }
        })
        .await,
        "the second gateway must learn about the node through etcd"
    );

    let mut seen = Vec::new();
    for addr in &addrs {
        let mut conn = Framed::new(TcpStream::connect(addr).await.unwrap(), ClusterCodec::new());
        conn.send(ClusterMessage::Register {
            node_id: format!("probe-{addr}"),
            token: "tok".to_string(),
            endpoints: vec![],
            metadata: HashMap::new(),
            role: NodeRole::Worker,
            trace_context: None,
        })
        .await
        .unwrap();
        let _ = conn.next().await;

        conn.send(ClusterMessage::ListNodes).await.unwrap();
        let mut ids = None;
        while let Some(Ok(msg)) = conn.next().await {
            if let ClusterMessage::NodeList { nodes } = msg {
                let mut list: Vec<String> = nodes.into_iter().map(|n| n.id).collect();
                list.retain(|id| !id.starts_with("probe-"));
                list.sort();
                ids = Some(list);
                break;
            }
        }
        seen.push(ids.expect("gateway must answer ListNodes"));
    }

    assert_eq!(
        seen[0], seen[1],
        "both gateways read the same etcd keyspace, so their node sets must match"
    );
    assert!(seen[0].contains(&"sdk-1".to_string()));

    cancel.cancel();
}

/// A killed process leaves its entry behind; only the lease removes it.
#[tokio::test]
async fn test_killed_node_entry_expires_within_lease_ttl() {
    let Some(eps) = endpoints() else { return };
    let namespace = unique_namespace("expiry");
    const LEASE_TTL_SECS: i64 = 3;

    let observer_cancel = CancellationToken::new();
    let observer = EtcdRegistry::connect(&config(&namespace, LEASE_TTL_SECS, eps.clone()))
        .await
        .expect("connect observer");
    observer.clone().spawn_background(observer_cancel.clone());

    let victim_cancel = CancellationToken::new();
    let victim = EtcdRegistry::connect(&config(&namespace, LEASE_TTL_SECS, eps))
        .await
        .expect("connect victim");
    victim.clone().spawn_background(victim_cancel.clone());
    ServiceRegistrar::register(victim.as_ref(), &node("doomed", 8082))
        .await
        .expect("register doomed");

    assert!(
        wait_until(Duration::from_secs(5), || {
            let observer = observer.clone();
            async move { observer.get_node("doomed").await.unwrap().is_some() }
        })
        .await,
        "the node must be visible before it can be shown to vanish"
    );

    // Cancelling the background tasks and dropping the handle without revoking is
    // what a `kill -9` leaves behind: nobody refreshes the lease and nobody
    // cleans up.
    victim_cancel.cancel();
    drop(victim);

    let expiry_budget = Duration::from_secs(LEASE_TTL_SECS as u64 + 8);
    assert!(
        wait_until(expiry_budget, || {
            let observer = observer.clone();
            async move { observer.get_node("doomed").await.unwrap().is_none() }
        })
        .await,
        "etcd must expire the lease and the watch must remove the node"
    );

    observer_cancel.cancel();
}