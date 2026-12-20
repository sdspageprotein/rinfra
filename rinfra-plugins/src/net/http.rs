use axum::routing::get;
use axum::{Json, Router};
use hyper::rt::Executor;
use hyper_util::{rt::TokioIo, server::conn::auto::Builder, service::TowerToHyperService};
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::net::middleware::HttpMiddlewareRegistry;
use rinfra_core::response::ApiResponse;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tower::Service;
use tracing::info;

/// One lifetime for HTTP connections and Hyper's per-stream tasks. Each
/// receiver is held until its future (including any response body) drops.
#[derive(Clone)]
pub(crate) struct HttpTasks {
    force: CancellationToken,
    active: tokio::sync::watch::Sender<()>,
}

impl HttpTasks {
    pub(crate) fn new(force: CancellationToken) -> Self {
        Self {
            force,
            active: tokio::sync::watch::channel(()).0,
        }
    }

    pub(crate) async fn wait(&self) {
        self.active.closed().await;
    }
}

impl<F: Future + Send + 'static> Executor<F> for HttpTasks {
    fn execute(&self, task: F) {
        let active = self.active.subscribe();
        let force = self.force.clone();
        tokio::spawn(async move {
            let _active = active;
            tokio::select! {
                biased;
                _ = force.cancelled() => {}
                _ = task => {}
            }
        });
    }
}

#[derive(Debug, Serialize)]
pub struct HealthData {
    pub status: String,
}

pub struct HttpServer {
    bind_addr: String,
    extra_routers: Vec<Router>,
    health_path: Option<String>,
    middleware_registry: HttpMiddlewareRegistry,
}

impl HttpServer {
    pub fn new(bind_addr: String) -> Self {
        Self {
            bind_addr,
            extra_routers: Vec::new(),
            health_path: Some("/health".into()),
            middleware_registry: HttpMiddlewareRegistry::new(),
        }
    }

    /// Pass None when the host owns all health endpoints.
    pub fn with_health_path(mut self, path: Option<String>) -> Self {
        self.health_path = path;
        self
    }

    pub fn merge_router(mut self, router: Router) -> Self {
        // Defer Axum's fallible merges to the router construction boundary.
        self.extra_routers.push(router);
        self
    }

    pub fn with_middleware_registry(mut self, registry: HttpMiddlewareRegistry) -> Self {
        self.middleware_registry = registry;
        self
    }

    pub fn router(self) -> Result<Router, AppError> {
        let addr = self.bind_addr.clone();
        Self::try_build_router(&addr, || self.assemble_router())
    }

    // Axum reports conflicting routes by panicking. Discard the partial router
    // and let the host unwind startup through its normal async shutdown path.
    pub(crate) fn try_build_router(
        listener: &str,
        build: impl FnOnce() -> Result<Router, AppError>,
    ) -> Result<Router, AppError> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(build)).map_err(|panic| {
            let reason = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("router construction panicked");
            AppError::new(
                ErrorCode::ServerStartFailed,
                format!("failed to build HTTP router for '{listener}': {reason}"),
            )
        })?
    }

    // Called inside try_build_router, alongside any host router factories and layers.
    pub(crate) fn assemble_router(self) -> Result<Router, AppError> {
        let mut router = Router::new();
        if let Some(path) = self.health_path {
            router = router.route(&path, get(health_handler));
        }

        for extra in self.extra_routers {
            router = router.merge(extra);
        }

        if !self.middleware_registry.is_empty() {
            let router_any: Box<dyn std::any::Any> = Box::new(router);
            let router_any = self.middleware_registry.apply_all(router_any)?;
            router = *router_any.downcast::<Router>().map_err(|_| {
                AppError::new(
                    ErrorCode::Internal,
                    "middleware pipeline did not return axum::Router".to_string(),
                )
            })?;
        }

        Ok(router)
    }

    pub async fn start(self, shutdown: CancellationToken) -> Result<(), AppError> {
        let addr = self.bind_addr.clone();
        let router = self.router()?;

        info!(addr = %addr, "HTTP server starting");

        let listener = tokio::net::TcpListener::bind(&addr).await.map_err(|e| {
            AppError::new(
                ErrorCode::ServerBindFailed,
                format!("failed to bind to {addr}: {e}"),
            )
        })?;

        info!(addr = %addr, "HTTP server listening");

        let force = CancellationToken::new();
        let _on_drop = force.clone().drop_guard();
        Self::serve(listener, router, shutdown, HttpTasks::new(force)).await
    }

    pub(crate) async fn serve(
        mut listener: tokio::net::TcpListener,
        router: Router,
        shutdown: CancellationToken,
        tasks: HttpTasks,
    ) -> Result<(), AppError> {
        // Axum's serve() spawns detached connection tasks. Drive the same
        // router through Hyper so forced shutdown can also stop those tasks.
        let mut make = router.into_make_service_with_connect_info::<std::net::SocketAddr>();
        loop {
            let (io, peer) = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                accepted = axum::serve::Listener::accept(&mut listener) => accepted,
            };
            let service = make.call(peer).await.unwrap_or_else(|never| match never {});
            let service = TowerToHyperService::new(service);
            let builder = Builder::new(tasks.clone());
            let stop = shutdown.clone();
            tasks.execute(async move {
                let conn = builder.serve_connection_with_upgrades(TokioIo::new(io), service);
                tokio::pin!(conn);
                let result = tokio::select! {
                    result = &mut conn => result,
                    _ = stop.cancelled() => {
                        conn.as_mut().graceful_shutdown();
                        conn.await
                    }
                };
                if let Err(e) = result {
                    tracing::debug!(%peer, error = %e, "HTTP connection closed");
                }
            });
        }
        drop(listener);
        tasks.wait().await;
        Ok(())
    }
}

async fn health_handler() -> Json<ApiResponse<HealthData>> {
    Json(ApiResponse::success(HealthData {
        status: "healthy".to_string(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use std::sync::Arc;
    use tower::util::ServiceExt;

    use super::super::middleware::builtin::RequestIdHttpMiddleware;

    fn default_server() -> HttpServer {
        HttpServer::new("0.0.0.0:8080".into())
    }

    fn server_with_request_id() -> HttpServer {
        let mut registry = HttpMiddlewareRegistry::new();
        registry
            .register(Arc::new(RequestIdHttpMiddleware))
            .unwrap();
        HttpServer::new("0.0.0.0:8080".into()).with_middleware_registry(registry)
    }

    #[test]
    fn standalone_route_conflicts_are_reported_when_building_the_router() {
        let route = Router::new().route("/status", get(|| async {}));
        let err = default_server()
            .merge_router(route.clone())
            .merge_router(route)
            .router()
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ServerStartFailed);
        assert!(err.message.contains("/status"));
    }

    #[tokio::test]
    async fn test_health_endpoint_returns_ok() {
        let server = default_server();
        let app = server.router().unwrap();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let body = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["code"], "OK");
        assert_eq!(json["data"]["status"], "healthy");
        assert_eq!(json["message"], "ok");
    }

    #[tokio::test]
    async fn test_unknown_route_returns_404() {
        let server = default_server();
        let app = server.router().unwrap();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/nonexistent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_request_id_header_present() {
        let server = server_with_request_id();
        let app = server.router().unwrap();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let request_id = response.headers().get("x-request-id");
        assert!(
            request_id.is_some(),
            "x-request-id header should be present"
        );
        let value = request_id.unwrap().to_str().unwrap();
        assert!(
            uuid::Uuid::parse_str(value).is_ok(),
            "x-request-id should be a valid UUID"
        );
    }
}
