#![cfg(feature = "cluster")]
//! Wire-level backward compatibility between mixed-version cluster peers.
//!
//! Both peers under test are driven with hand-written frames that match what a
//! pre-upgrade build put on the wire (4-byte big-endian length + JSON, without
//! the fields this change introduced). Asserting on raw bytes is the only way to
//! pin the compatibility contract, since a typed `ClusterMessage` always
//! serializes the current field set.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rinfra_core::cluster::{
    ClusterMessage, DiscoveryFilter, NodeRegistry, NodeStatus, METADATA_SERVICE_NAME,
};
use rinfra_core::config::ClusterPluginConfigs;
use rinfra_plugins::cluster::codec::ClusterCodec;
use rinfra_plugins::cluster::registry::ConnectedRegistry;
use rinfra_plugins::cluster::server::ClusterServer;
use rinfra_plugins::ClusterConnection;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

/// Encodes a raw JSON payload the way `ClusterCodec` would, so a legacy payload
/// can be injected without going through the current message types.
fn legacy_frame(json: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + json.len());
    buf.extend_from_slice(&(json.len() as u32).to_be_bytes());
    buf.extend_from_slice(json.as_bytes());
    buf
}

/// `Register` as emitted before `trace_context` existed.
const LEGACY_REGISTER: &str = r#"{
    "Register": {
        "node_id": "legacy-w1",
        "role": "Worker",
        "endpoints": [{ "protocol": "http", "address": "127.0.0.1:9101" }],
        "metadata": { "service.name": "api" },
        "token": "tok"
    }
}"#;

/// `NodeList` as emitted before `status` / `last_seen_unix_ms` existed.
const LEGACY_NODE_LIST: &str = r#"{
    "NodeList": {
        "nodes": [
            {
                "id": "legacy-peer",
                "role": "Worker",
                "endpoints": [{ "protocol": "http", "address": "127.0.0.1:9102" }],
                "metadata": { "service.name": "api" }
            }
        ]
    }
}"#;

/// New main node: old worker registers with a pre-upgrade payload and must end
/// up discoverable as `Online`.
#[tokio::test]
async fn test_register_legacy_worker_payload_returns_ack_and_online_node() {
    let registry = Arc::new(ConnectedRegistry::new(60));
    let cancel = CancellationToken::new();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);

    let server = ClusterServer::new(registry.clone(), "tok".to_string(), 60);
    let bind_addr = addr.clone();
    let c = cancel.clone();
    tokio::spawn(async move {
        let _ = server.run(&bind_addr, c).await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream.write_all(&legacy_frame(LEGACY_REGISTER)).await.unwrap();
    stream.flush().await.unwrap();

    let mut framed = Framed::new(stream, ClusterCodec::new());
    let ack = framed.next().await.unwrap().unwrap();
    assert!(
        matches!(ack, ClusterMessage::RegisterAck { success: true, .. }),
        "legacy register payload must be accepted, got {ack:?}"
    );

    let discovered = registry
        .discover(&DiscoveryFilter::service("api").with_protocol("http"))
        .await
        .unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].id, "legacy-w1");
    assert_eq!(discovered[0].status, NodeStatus::Online);

    cancel.cancel();
}

/// Old main node: it pushes a node list without `status`, and the upgraded
/// worker must still populate its discovery cache instead of dropping the frame.
#[tokio::test]
async fn test_node_list_legacy_main_payload_is_discoverable_as_online() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut framed = Framed::new(stream, ClusterCodec::new());
                while let Some(Ok(msg)) = framed.next().await {
                    if matches!(msg, ClusterMessage::Register { .. }) {
                        let _ = framed
                            .send(ClusterMessage::RegisterAck {
                                success: true,
                                error: None,
                            })
                            .await;
                        // Written straight to the socket: the typed encoder would
                        // add the very fields this test needs absent.
                        let _ = framed
                            .get_mut()
                            .write_all(&legacy_frame(LEGACY_NODE_LIST))
                            .await;
                    }
                }
            });
        }
    });

    let config = ClusterPluginConfigs {
        mode: "cluster".to_string(),
        role: "worker".to_string(),
        main_address: addr,
        node_id: "w1".to_string(),
        ping_interval_secs: 60,
        ..Default::default()
    };
    let conn = ClusterConnection::new(&config, vec![], HashMap::new());
    let cached = conn.cached_nodes();
    let shutdown = CancellationToken::new();
    conn.spawn_background(shutdown.clone());

    let mut nodes = Vec::new();
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        nodes = cached.list_nodes().await.unwrap();
        if !nodes.is_empty() {
            break;
        }
    }

    assert_eq!(nodes.len(), 1, "legacy node list frame must not be dropped");
    assert_eq!(nodes[0].id, "legacy-peer");
    assert_eq!(nodes[0].status, NodeStatus::Online);
    assert_eq!(nodes[0].last_seen_unix_ms, 0);
    assert_eq!(
        nodes[0].metadata.get(METADATA_SERVICE_NAME).map(String::as_str),
        Some("api")
    );

    // A missing status must not exclude the node from discovery either.
    let discovered = cached
        .discover(&DiscoveryFilter::service("api"))
        .await
        .unwrap();
    assert_eq!(discovered.len(), 1);

    shutdown.cancel();
}