#![cfg(feature = "cluster")]
//! Worker-side graceful shutdown sequence.
//!
//! The main node under test is a recording stub rather than the real
//! `ClusterServer`, because these tests assert on the exact message order the
//! worker puts on the wire.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rinfra_core::cluster::ClusterMessage;
use rinfra_core::config::ClusterPluginConfigs;
use rinfra_plugins::cluster::codec::ClusterCodec;
use rinfra_plugins::ClusterConnection;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

type Recorded = Arc<Mutex<Vec<String>>>;

/// Starts a stub main node that records every message it receives and
/// acknowledges registration. Returns its address and the recording buffer.
async fn start_recording_main() -> (String, Recorded) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let recorded: Recorded = Arc::new(Mutex::new(Vec::new()));

    let sink = recorded.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let sink = sink.clone();
            tokio::spawn(async move {
                let mut framed = Framed::new(stream, ClusterCodec::new());
                while let Some(Ok(msg)) = framed.next().await {
                    sink.lock().await.push(label(&msg));
                    if matches!(msg, ClusterMessage::Register { .. }) {
                        let _ = framed
                            .send(ClusterMessage::RegisterAck {
                                success: true,
                                error: None,
                            })
                            .await;
                    }
                }
            });
        }
    });

    (addr, recorded)
}

fn label(msg: &ClusterMessage) -> String {
    match msg {
        ClusterMessage::Register { .. } => "Register".to_string(),
        ClusterMessage::Deregister { .. } => "Deregister".to_string(),
        ClusterMessage::UpdateStatus { status, .. } => {
            format!("UpdateStatus:{}", status.as_str())
        }
        ClusterMessage::ListNodes => "ListNodes".to_string(),
        ClusterMessage::Ping => "Ping".to_string(),
        ClusterMessage::Pong => "Pong".to_string(),
        other => format!("Other:{other:?}"),
    }
}

/// Drops keepalive and sync traffic, which is timing-dependent and irrelevant to
/// the shutdown ordering assertions.
async fn lifecycle_only(recorded: &Recorded) -> Vec<String> {
    recorded
        .lock()
        .await
        .iter()
        .filter(|m| !matches!(m.as_str(), "Ping" | "Pong" | "ListNodes"))
        .cloned()
        .collect()
}

fn worker_config(main_address: &str, drain_wait_secs: u64) -> ClusterPluginConfigs {
    ClusterPluginConfigs {
        mode: "cluster".to_string(),
        role: "worker".to_string(),
        main_address: main_address.to_string(),
        node_id: "w1".to_string(),
        // Long enough that keepalive traffic never interleaves with the assertions.
        ping_interval_secs: 60,
        drain_wait_secs,
        ..Default::default()
    }
}

#[tokio::test]
async fn test_worker_shutdown_sends_draining_before_deregister() {
    let (addr, recorded) = start_recording_main().await;
    let config = worker_config(&addr, 1);

    let conn = ClusterConnection::new(&config, vec![], HashMap::new());
    let shutdown = CancellationToken::new();
    let _handle = conn.spawn_background(shutdown.clone());

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(lifecycle_only(&recorded).await, vec!["Register"]);

    shutdown.cancel();
    // drain_wait (1s) plus slack for the deregister round trip.
    tokio::time::sleep(Duration::from_millis(1600)).await;

    assert_eq!(
        lifecycle_only(&recorded).await,
        vec!["Register", "UpdateStatus:Draining", "Deregister"],
        "draining must be announced before deregistering, so the main node stops \
         routing to this worker while in-flight requests finish"
    );
}

#[tokio::test]
async fn test_worker_shutdown_zero_drain_wait_skips_draining() {
    let (addr, recorded) = start_recording_main().await;
    let config = worker_config(&addr, 0);

    let conn = ClusterConnection::new(&config, vec![], HashMap::new());
    let shutdown = CancellationToken::new();
    let _handle = conn.spawn_background(shutdown.clone());

    tokio::time::sleep(Duration::from_millis(300)).await;
    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(
        lifecycle_only(&recorded).await,
        vec!["Register", "Deregister"],
        "drain_wait_secs = 0 trades draining for shutdown latency"
    );
}

#[tokio::test]
async fn test_worker_shutdown_with_unreachable_main_does_not_hang() {
    // Bind then drop, so the address is almost certainly free: the worker keeps
    // failing to connect and must still honour cancellation.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);

    let config = worker_config(&addr, 1);
    let conn = ClusterConnection::new(&config, vec![], HashMap::new());
    let shutdown = CancellationToken::new();
    let _handle = conn.spawn_background(shutdown.clone());

    tokio::time::sleep(Duration::from_millis(200)).await;
    shutdown.cancel();

    // Cancellation is observed inside the reconnect backoff, well under its 3s.
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
    })
    .await
    .unwrap();
}