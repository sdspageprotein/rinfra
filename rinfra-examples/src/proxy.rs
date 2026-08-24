use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::{Json, Router};
use rinfra_core::cluster::{DiscoveryFilter, NodeRegistry};
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::response::ApiResponse;
use rinfra_core::AppState;
use tracing::{debug, error, warn};

/// Service this gateway forwards to, matched against the `service.name`
/// metadata key that every node advertises.
const UPSTREAM_SERVICE: &str = "web";
const UPSTREAM_PROTOCOL: &str = "http";

#[derive(Clone)]
struct ProxyState {
    registry: Arc<dyn NodeRegistry>,
    filter: DiscoveryFilter,
    counter: Arc<AtomicUsize>,
    client: reqwest::Client,
}

pub fn proxy_router(state: Arc<AppState>) -> Router {
    // `node_registry()` is populated on main and worker nodes alike, so this
    // works regardless of the role this gateway runs as.
    let registry = state
        .node_registry()
        .expect("NodeRegistry not found in AppState; cluster mode required")
        .clone();

    let proxy_state = ProxyState {
        registry,
        filter: DiscoveryFilter::service(UPSTREAM_SERVICE).with_protocol(UPSTREAM_PROTOCOL),
        counter: Arc::new(AtomicUsize::new(0)),
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest client"),
    };

    Router::new()
        .route("/{*path}", any(proxy_handler))
        .route("/", any(proxy_handler))
        .with_state(proxy_state)
}

/// Round-robins over the upstream endpoints currently eligible for traffic.
///
/// Status filtering lives in `discover_endpoints()`, so `Offline` and `Draining`
/// nodes are excluded here without any hand-written status check.
async fn pick_web_backend(state: &ProxyState) -> Option<String> {
    let endpoints = match state.registry.discover_endpoints(&state.filter).await {
        Ok(endpoints) => endpoints,
        Err(e) => {
            error!(error = %e, "discovery failed");
            return None;
        }
    };

    if endpoints.is_empty() {
        return None;
    }

    let idx = state.counter.fetch_add(1, Ordering::Relaxed) % endpoints.len();
    let addr = endpoints[idx].address.as_str();
    let url = if addr.starts_with("http") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    };
    Some(url)
}

async fn proxy_handler(State(state): State<ProxyState>, req: Request<Body>) -> Response {
    let backend = match pick_web_backend(&state).await {
        Some(b) => b,
        None => {
            warn!(
                service = UPSTREAM_SERVICE,
                protocol = UPSTREAM_PROTOCOL,
                code = ErrorCode::ClusterNoHealthyNode.as_str(),
                "no healthy upstream node for this request"
            );
            let err = AppError::new(
                ErrorCode::ClusterNoHealthyNode,
                format!(
                    "no Online node advertises service.name={UPSTREAM_SERVICE} with a {UPSTREAM_PROTOCOL} endpoint"
                ),
            );
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ApiResponse::error(&err)),
            )
                .into_response();
        }
    };
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let query = parts
        .uri
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let upstream_url = format!("{backend}{path}{query}");

    debug!(upstream = %upstream_url, "forwarding request");

    let body_bytes = match axum::body::to_bytes(body, 10 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            error!(error = %e, "failed to read request body");
            return (StatusCode::BAD_REQUEST, "failed to read body").into_response();
        }
    };

    let method = match parts.method {
        axum::http::Method::GET => reqwest::Method::GET,
        axum::http::Method::POST => reqwest::Method::POST,
        axum::http::Method::PUT => reqwest::Method::PUT,
        axum::http::Method::DELETE => reqwest::Method::DELETE,
        axum::http::Method::PATCH => reqwest::Method::PATCH,
        axum::http::Method::HEAD => reqwest::Method::HEAD,
        axum::http::Method::OPTIONS => reqwest::Method::OPTIONS,
        _ => reqwest::Method::GET,
    };

    let mut builder = state.client.request(method, &upstream_url);
    for (key, value) in &parts.headers {
        if key == "host" {
            continue;
        }
        if let Ok(v) = value.to_str() {
            builder = builder.header(key.as_str(), v);
        }
    }

    if !body_bytes.is_empty() {
        builder = builder.body(body_bytes);
    }

    let upstream_resp = match builder.send().await {
        Ok(r) => r,
        Err(e) => {
            error!(error = %e, upstream = %upstream_url, "upstream request failed");
            return (StatusCode::BAD_GATEWAY, "upstream request failed").into_response();
        }
    };

    let status = StatusCode::from_u16(upstream_resp.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

    let mut response = Response::builder().status(status);
    for (key, value) in upstream_resp.headers() {
        if let (Ok(name), Ok(val)) = (
            HeaderName::try_from(key.as_str()),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            response = response.header(name, val);
        }
    }

    let resp_body = match upstream_resp.bytes().await {
        Ok(b) => b,
        Err(e) => {
            error!(error = %e, "failed to read upstream response");
            return (StatusCode::BAD_GATEWAY, "failed to read upstream").into_response();
        }
    };

    response
        .body(Body::from(resp_body))
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::{
        Endpoint, NodeInfo, NodeRole, NodeStatus, METADATA_SERVICE_NAME,
    };
    use std::collections::HashMap;

    struct StubRegistry {
        nodes: Vec<NodeInfo>,
    }

    #[async_trait::async_trait]
    impl NodeRegistry for StubRegistry {
        async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError> {
            Ok(self.nodes.iter().find(|n| n.id == node_id).cloned())
        }

        async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError> {
            Ok(self.nodes.clone())
        }
    }

    fn web_node(id: &str, address: &str, status: NodeStatus) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![Endpoint {
                protocol: "http".into(),
                address: address.into(),
            }],
            metadata: HashMap::from([(
                METADATA_SERVICE_NAME.to_string(),
                UPSTREAM_SERVICE.to_string(),
            )]),
            status,
            last_seen_unix_ms: 0,
        }
    }

    fn state_with(nodes: Vec<NodeInfo>) -> ProxyState {
        ProxyState {
            registry: Arc::new(StubRegistry { nodes }),
            filter: DiscoveryFilter::service(UPSTREAM_SERVICE).with_protocol(UPSTREAM_PROTOCOL),
            counter: Arc::new(AtomicUsize::new(0)),
            client: reqwest::Client::new(),
        }
    }

    #[tokio::test]
    async fn test_pick_web_backend_skips_offline_nodes() {
        let state = state_with(vec![
            web_node("offline", "10.0.0.1:8081", NodeStatus::Offline),
            web_node("draining", "10.0.0.2:8081", NodeStatus::Draining),
            web_node("online", "10.0.0.3:8081", NodeStatus::Online),
        ]);

        // Every pick must land on the one healthy node, not just the first one.
        for _ in 0..5 {
            assert_eq!(
                pick_web_backend(&state).await.unwrap(),
                "http://10.0.0.3:8081"
            );
        }
    }

    #[tokio::test]
    async fn test_pick_web_backend_empty_returns_none() {
        let state = state_with(vec![]);
        assert!(pick_web_backend(&state).await.is_none());
    }

    #[tokio::test]
    async fn test_pick_web_backend_all_unhealthy_returns_none() {
        let state = state_with(vec![
            web_node("offline", "10.0.0.1:8081", NodeStatus::Offline),
            web_node("draining", "10.0.0.2:8081", NodeStatus::Draining),
        ]);
        assert!(pick_web_backend(&state).await.is_none());
    }

    #[tokio::test]
    async fn test_pick_web_backend_ignores_other_services() {
        let mut other = web_node("api-1", "10.0.0.9:9090", NodeStatus::Online);
        other
            .metadata
            .insert(METADATA_SERVICE_NAME.to_string(), "api".to_string());

        let state = state_with(vec![
            other,
            web_node("web-1", "10.0.0.3:8081", NodeStatus::Online),
        ]);
        assert_eq!(
            pick_web_backend(&state).await.unwrap(),
            "http://10.0.0.3:8081"
        );
    }

    #[tokio::test]
    async fn test_pick_web_backend_round_robins_over_healthy_nodes() {
        let state = state_with(vec![
            web_node("w1", "10.0.0.1:8081", NodeStatus::Online),
            web_node("w2", "10.0.0.2:8081", NodeStatus::Online),
        ]);

        let first = pick_web_backend(&state).await.unwrap();
        let second = pick_web_backend(&state).await.unwrap();
        assert_ne!(first, second, "consecutive picks must rotate");
        assert_eq!(pick_web_backend(&state).await.unwrap(), first);
    }

    #[tokio::test]
    async fn test_pick_web_backend_prefixes_bare_address_with_scheme() {
        let state = state_with(vec![web_node("w1", "10.0.0.1:8081", NodeStatus::Online)]);
        assert!(pick_web_backend(&state).await.unwrap().starts_with("http://"));
    }
}
