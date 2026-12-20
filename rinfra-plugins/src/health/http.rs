use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use rinfra_core::appstate::AppState;
use rinfra_core::plugin::HealthStatus;
use serde::Serialize;

#[derive(Serialize)]
struct LivenessResponse {
    status: &'static str,
}

#[derive(Serialize)]
struct ReadinessResponse {
    status: &'static str,
    checks: Vec<CheckResult>,
}

#[derive(Serialize)]
struct CheckResult {
    name: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

async fn healthz_handler() -> Json<LivenessResponse> {
    Json(LivenessResponse { status: "alive" })
}

pub(crate) struct ShutdownSignal(pub tokio_util::sync::CancellationToken);

async fn readyz_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let checks = if let Some(registry) = state.health_checkers() {
        futures_util::future::join_all(registry.checkers().iter().map(|checker| async move {
            let result = tokio::time::timeout(std::time::Duration::from_secs(5), checker.check())
                .await
                .unwrap_or_else(|_| {
                    rinfra_core::plugin::HealthCheckResult::unhealthy("probe timed out")
                });
            CheckResult {
                name: checker.name().to_string(),
                status: match result.status {
                    HealthStatus::Healthy => "ok",
                    HealthStatus::Degraded => "degraded",
                    HealthStatus::Unhealthy => "fail",
                },
                error: result.error,
            }
        }))
        .await
    } else {
        Vec::new()
    };
    let stopping = state
        .get::<ShutdownSignal>()
        .is_some_and(|s| s.0.is_cancelled());
    let all_ok = !stopping && checks.iter().all(|check| check.status == "ok");

    let status_code = if all_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    let resp = ReadinessResponse {
        status: if all_ok { "ready" } else { "not_ready" },
        checks,
    };

    (status_code, Json(resp))
}

pub fn health_router(state: Arc<AppState>) -> Router {
    let health = &state.config.plugins.health;
    if !health.enabled {
        return Router::new();
    }
    Router::new()
        .route(&health.liveness_path, get(healthz_handler))
        .route(&health.readiness_path, get(readyz_handler))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use rinfra_core::config::RinfraConfig;
    use tower::util::ServiceExt;

    fn test_state() -> Arc<AppState> {
        Arc::new(AppState::new(RinfraConfig::default()))
    }

    #[tokio::test]
    async fn test_healthz_returns_alive() {
        let app = health_router(test_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "alive");
    }

    #[tokio::test]
    async fn draining_node_is_not_ready_even_with_no_external_probes() {
        let mut state = AppState::new(RinfraConfig::default());
        let token = tokio_util::sync::CancellationToken::new();
        state.set(ShutdownSignal(token.clone()));
        let router = health_router(Arc::new(state));
        token.cancel();
        let request = Request::builder()
            .uri("/readyz")
            .body(Body::empty())
            .unwrap();
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_readyz_no_deps_returns_ready() {
        let app = health_router(test_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ready");
        assert!(json["checks"].as_array().unwrap().is_empty());
    }
}
