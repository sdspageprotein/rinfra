#![cfg(all(feature = "http-server", feature = "http-client"))]
//! End-to-end check that the "ip" rate limit key strategy actually sees the
//! peer address. This only works when the server is started through
//! `HttpServer::start`, which installs `ConnectInfo<SocketAddr>`; a plain
//! `axum::serve(listener, router)` would leave the key at "unknown" and the
//! limiter would degrade to one shared global bucket.

use std::sync::Arc;
use std::time::Duration;

use rinfra_core::config::MemoryRateLimitConfig;
use rinfra_core::net::middleware::HttpMiddlewareRegistry;
use rinfra_plugins::net::middleware::builtin::RateLimitHttpMiddleware;
use rinfra_plugins::net::middleware::RateLimitState;
use rinfra_plugins::net::HttpServer;
use rinfra_plugins::MemoryRateLimiter;
use tokio_util::sync::CancellationToken;

/// Reserves a port by binding and immediately releasing it. `HttpServer::start`
/// binds its own listener, so the port has to be known up front.
async fn free_port() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

/// Waits for the listener without sending an HTTP request, so readiness
/// probing does not consume rate limit tokens.
async fn wait_until_listening(addr: &str) {
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server did not start listening on {addr}");
}

/// One token total, refilled at one per second: a second immediate request from
/// the same peer is always over quota.
fn rate_limited_server(addr: String) -> HttpServer {
    let config = MemoryRateLimitConfig {
        enabled: true,
        requests_per_second: 1,
        burst_size: 1,
        ..Default::default()
    };
    let mut registry = HttpMiddlewareRegistry::new();
    registry
        .register(Arc::new(RateLimitHttpMiddleware::new(Arc::new(
            RateLimitState {
                fail_open: false,
                limiter: Arc::new(MemoryRateLimiter::new(&config)),
                key_strategy: "ip".to_string(),
            },
        ))))
        .unwrap();
    HttpServer::new(addr).with_middleware_registry(registry)
}

#[tokio::test]
async fn test_start_ip_strategy_second_request_from_same_peer_returns_429() {
    let addr = format!("127.0.0.1:{}", free_port().await);
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let server = rate_limited_server(addr.clone());
    let handle = tokio::spawn(async move { server.start(server_shutdown).await });

    wait_until_listening(&addr).await;

    let url = format!("http://{addr}/health");
    let first = reqwest::get(&url).await.unwrap();
    assert_eq!(first.status(), 200, "first request is within the burst");
    let first_body: serde_json::Value = first.json().await.unwrap();
    assert_eq!(first_body["code"], "OK");

    // A fresh connection from a new source port: the bucket is keyed by peer
    // address, so this still hits the same exhausted bucket.
    let second = reqwest::get(&url).await.unwrap();
    assert_eq!(
        second.status(),
        429,
        "second request from the same peer address must be rejected"
    );
    assert!(
        second.headers().contains_key("retry-after"),
        "429 response must carry a retry-after header"
    );
    let second_body: serde_json::Value = second.json().await.unwrap();
    assert_eq!(second_body["code"], "RATE_LIMIT_EXCEEDED");
    assert!(second_body["data"].is_null());

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
}

#[tokio::test]
async fn test_start_cancelling_token_shuts_server_down_with_ok() {
    let addr = format!("127.0.0.1:{}", free_port().await);
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let server = HttpServer::new(addr.clone());
    let handle = tokio::spawn(async move { server.start(server_shutdown).await });

    wait_until_listening(&addr).await;
    shutdown.cancel();

    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("graceful shutdown should finish well before the timeout")
        .expect("server task should not panic");
    assert!(
        result.is_ok(),
        "graceful shutdown should return Ok, got {result:?}"
    );
}