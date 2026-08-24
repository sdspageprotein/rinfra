use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::body::Bytes;
use axum::http::header::{HeaderValue, CONTENT_TYPE};
use axum::http::{Request, Response, StatusCode};
use rinfra_core::audit::{AuditEvent, AuditLogger, AuditOutcome};
use rinfra_core::error::ErrorCode;
use rinfra_core::response::ApiResponse;
use tower::{Layer, Service};

use super::store::AdminTokenStore;

/// Tower layer that enforces admin token authentication.
#[derive(Clone)]
pub struct AdminAuthLayer {
    store: Arc<AdminTokenStore>,
    exclude_paths: Vec<String>,
    audit: Option<Arc<dyn AuditLogger>>,
}

impl AdminAuthLayer {
    pub fn new(store: Arc<AdminTokenStore>, exclude_paths: Vec<String>) -> Self {
        Self {
            store,
            exclude_paths,
            audit: None,
        }
    }

    pub fn with_audit(mut self, audit: Arc<dyn AuditLogger>) -> Self {
        self.audit = Some(audit);
        self
    }
}

impl<S> Layer<S> for AdminAuthLayer {
    type Service = AdminAuthService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        AdminAuthService {
            inner,
            store: self.store.clone(),
            exclude_paths: self.exclude_paths.clone(),
            audit: self.audit.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AdminAuthService<S> {
    inner: S,
    store: Arc<AdminTokenStore>,
    exclude_paths: Vec<String>,
    audit: Option<Arc<dyn AuditLogger>>,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for AdminAuthService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Send + 'static,
    ResBody: From<Bytes>,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let path = req.uri().path().to_string();

        if path_excluded(&path, &self.exclude_paths) {
            let mut svc = self.inner.clone();
            return Box::pin(async move { svc.call(req).await });
        }

        let token = extract_token(&req);
        let store = self.store.clone();
        let audit = self.audit.clone();
        let mut svc = self.inner.clone();

        Box::pin(async move {
            let token = match token {
                Some(t) => t,
                None => {
                    emit_audit(&audit, "anonymous", &path, AuditOutcome::Denied).await;
                    return Ok(unauthorized(
                        ErrorCode::AdminTokenMissing,
                        "missing admin token — provide Authorization: Bearer <token> or X-Admin-Token header",
                    ));
                }
            };

            match store.verify(&token) {
                Some(info) => {
                    emit_audit(&audit, &info.label, &path, AuditOutcome::Success).await;
                    let mut req = req;
                    req.extensions_mut().insert(info);
                    svc.call(req).await
                }
                None => {
                    emit_audit(&audit, "unknown", &path, AuditOutcome::Denied).await;
                    Ok(unauthorized(
                        ErrorCode::AdminTokenInvalid,
                        "invalid or expired admin token",
                    ))
                }
            }
        })
    }
}

/// Decides whether a request path is exempt from admin token authentication.
///
/// A plain `starts_with` check leaks access: with `/api/admin/health` excluded
/// it also exempts `/api/admin/healthz-dump`. Matching is therefore either
/// exact or on a `/` segment boundary.
///
/// This mirrors `path_excluded` in `rinfra-plugins`; it is not shared because
/// that copy lives behind the `jwt-auth` feature, which this crate disables.
fn path_excluded(path: &str, excludes: &[String]) -> bool {
    excludes.iter().any(|raw| {
        let exclude = raw.trim();
        if exclude.is_empty() {
            return false;
        }
        // Trailing slashes are cosmetic: `/api/admin/health/` and
        // `/api/admin/health` describe the same subtree.
        let exclude = exclude.trim_end_matches('/');
        if exclude.is_empty() {
            // The entry was just "/": that means the root path, not every path.
            return path == "/";
        }
        path == exclude
            || path
                .strip_prefix(exclude)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

fn extract_token<B>(req: &Request<B>) -> Option<String> {
    if let Some(val) = req.headers().get("x-admin-token") {
        if let Ok(s) = val.to_str() {
            return Some(s.to_string());
        }
    }

    if let Some(val) = req.headers().get("authorization") {
        if let Ok(s) = val.to_str() {
            if let Some(token) = s.strip_prefix("Bearer ") {
                return Some(token.to_string());
            }
        }
    }

    None
}

/// Builds a 401 response carrying the project's unified envelope so callers can
/// distinguish "no token supplied" from "token rejected" without guessing.
fn unauthorized<B: From<Bytes>>(code: ErrorCode, message: &str) -> Response<B> {
    let payload = ApiResponse::<()> {
        code: code.as_str().to_string(),
        data: None,
        message: message.to_string(),
    };
    // Serializing three owned strings cannot fail; the fallback keeps the error
    // code observable even if it somehow did.
    let bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| {
        format!(r#"{{"code":"{}","data":null,"message":""}}"#, code.as_str()).into_bytes()
    });

    let mut resp = Response::new(B::from(Bytes::from(bytes)));
    *resp.status_mut() = StatusCode::UNAUTHORIZED;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp
}

async fn emit_audit(
    audit: &Option<Arc<dyn AuditLogger>>,
    actor: &str,
    path: &str,
    outcome: AuditOutcome,
) {
    if let Some(logger) = audit {
        let event = AuditEvent::new(actor, "admin.access", "admin_api", outcome)
            .details(serde_json::json!({ "path": path }));
        if let Err(e) = logger.log(event).await {
            tracing::warn!(error = %e, "failed to write audit log");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::store::AdminTokenInfo;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use axum::routing::get;
    use axum::Router;
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;

    async fn dummy_handler(
        info: Option<axum::Extension<AdminTokenInfo>>,
    ) -> axum::Json<serde_json::Value> {
        match info {
            Some(axum::Extension(info)) => {
                axum::Json(serde_json::json!({"role": info.role.to_string(), "label": info.label}))
            }
            None => axum::Json(serde_json::json!({"role": "anonymous"})),
        }
    }

    fn temp_path() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("rinfra_auth_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("tokens.json")
    }

    #[tokio::test]
    async fn test_auth_layer_rejects_no_token() {
        let path = temp_path();
        let store = Arc::new(AdminTokenStore::load(&path).unwrap());
        store
            .create_token(super::super::store::AdminRole::Root, "root".into(), None)
            .unwrap();

        let app = Router::new()
            .route("/api/admin/test", get(dummy_handler))
            .layer(AdminAuthLayer::new(store, vec![]));

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn test_auth_layer_accepts_valid_bearer() {
        let path = temp_path();
        let store = Arc::new(AdminTokenStore::load(&path).unwrap());
        let (token, _) = store
            .create_token(super::super::store::AdminRole::Root, "root".into(), None)
            .unwrap();

        let app = Router::new()
            .route("/api/admin/test", get(dummy_handler))
            .layer(AdminAuthLayer::new(store, vec![]));

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/test")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn test_auth_layer_accepts_x_admin_token() {
        let path = temp_path();
        let store = Arc::new(AdminTokenStore::load(&path).unwrap());
        let (token, _) = store
            .create_token(super::super::store::AdminRole::Admin, "admin".into(), None)
            .unwrap();

        let app = Router::new()
            .route("/api/admin/test", get(dummy_handler))
            .layer(AdminAuthLayer::new(store, vec![]));

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/test")
                    .header("x-admin-token", &token)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn test_auth_layer_exclude_paths() {
        let path = temp_path();
        let store = Arc::new(AdminTokenStore::load(&path).unwrap());

        let app = Router::new()
            .route("/api/admin/health", get(dummy_handler))
            .route("/api/admin/config", get(dummy_handler))
            .layer(AdminAuthLayer::new(
                store,
                vec!["/api/admin/health".to_string()],
            ));

        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/config")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // ── Exclude path matching ────────────────────────────────────────

    fn excludes(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_path_excluded_exact_match_returns_true() {
        assert!(path_excluded(
            "/api/admin/health",
            &excludes(&["/api/admin/health"])
        ));
    }

    #[test]
    fn test_path_excluded_segment_boundary_prefix_returns_true() {
        assert!(path_excluded(
            "/api/admin/health/detail",
            &excludes(&["/api/admin/health"])
        ));
    }

    #[test]
    fn test_path_excluded_partial_segment_returns_false() {
        // The bug this guards against: `/api/admin/healthz-dump` must not
        // inherit the exemption granted to `/api/admin/health`.
        assert!(!path_excluded(
            "/api/admin/healthz-dump",
            &excludes(&["/api/admin/health"])
        ));
    }

    #[test]
    fn test_path_excluded_trailing_slash_entry_matches_both_forms() {
        let list = excludes(&["/api/admin/health/"]);
        assert!(path_excluded("/api/admin/health", &list));
        assert!(path_excluded("/api/admin/health/detail", &list));
        assert!(!path_excluded("/api/admin/healthz-dump", &list));
    }

    #[test]
    fn test_path_excluded_empty_entry_matches_nothing() {
        assert!(!path_excluded("/api/admin/info", &excludes(&["", "  "])));
    }

    #[test]
    fn test_path_excluded_root_entry_matches_only_root() {
        let list = excludes(&["/"]);
        assert!(path_excluded("/", &list));
        assert!(!path_excluded("/api/admin/info", &list));
    }

    async fn response_code(resp: Response<Body>) -> String {
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        json["code"].as_str().unwrap_or_default().to_string()
    }

    #[tokio::test]
    async fn test_auth_layer_segment_boundary_paths_pass_and_partial_prefix_denied() {
        let path = temp_path();
        let store = Arc::new(AdminTokenStore::load(&path).unwrap());

        let app = Router::new()
            .route("/api/admin/health", get(dummy_handler))
            .route("/api/admin/health/detail", get(dummy_handler))
            .route("/api/admin/healthz-dump", get(dummy_handler))
            .layer(AdminAuthLayer::new(
                store,
                vec!["/api/admin/health".to_string()],
            ));

        for uri in ["/api/admin/health", "/api/admin/health/detail"] {
            let resp = app
                .clone()
                .oneshot(HttpRequest::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{uri} should be excluded");
        }

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/healthz-dump")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response_code(resp).await, "ADMIN_TOKEN_MISSING");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn test_auth_layer_invalid_token_returns_admin_token_invalid() {
        let path = temp_path();
        let store = Arc::new(AdminTokenStore::load(&path).unwrap());
        store
            .create_token(super::super::store::AdminRole::Root, "root".into(), None)
            .unwrap();

        let app = Router::new()
            .route("/api/admin/test", get(dummy_handler))
            .layer(AdminAuthLayer::new(store, vec![]));

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/admin/test")
                    .header("x-admin-token", "not-a-real-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response_code(resp).await, "ADMIN_TOKEN_INVALID");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
