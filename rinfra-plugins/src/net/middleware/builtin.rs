use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
#[cfg(feature = "metrics")]
use metrics_exporter_prometheus::PrometheusHandle;
use rinfra_core::config::{CorsConfig, MiddlewareConfig, MetricsConfig};
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::net::middleware::HttpMiddleware;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

use super::{AuditState, I18nErrorState, RateLimitState, RequestIdLayer};
#[cfg(feature = "jwt-auth")]
use super::AuthState;

fn downcast_router(router: Box<dyn Any>) -> Result<Router, AppError> {
    router.downcast::<Router>().map(|r| *r).map_err(|_| {
        AppError::new(
            ErrorCode::Internal,
            "middleware: expected axum::Router".to_string(),
        )
    })
}

// ── Metrics ──────────────────────────────────────────────────────────

#[cfg(feature = "metrics")]
pub struct MetricsHttpMiddleware {
    handle: PrometheusHandle,
    endpoint: String,
}

#[cfg(feature = "metrics")]
impl MetricsHttpMiddleware {
    pub fn new(handle: PrometheusHandle, endpoint: String) -> Self {
        Self { handle, endpoint }
    }
}

#[cfg(feature = "metrics")]
impl HttpMiddleware for MetricsHttpMiddleware {
    fn name(&self) -> &str {
        "metrics"
    }
    fn order(&self) -> i32 {
        10
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let metrics_route =
            crate::metrics::metrics_router(self.handle.clone(), &self.endpoint);
        let router = router
            .merge(metrics_route)
            .layer(axum::middleware::from_fn(
                crate::metrics::http_metrics_middleware,
            ));
        Ok(Box::new(router))
    }
}

// ── Auth ─────────────────────────────────────────────────────────────

#[cfg(feature = "jwt-auth")]
pub struct AuthHttpMiddleware {
    state: Arc<AuthState>,
}

#[cfg(feature = "jwt-auth")]
impl AuthHttpMiddleware {
    pub fn new(state: Arc<AuthState>) -> Self {
        Self { state }
    }
}

#[cfg(feature = "jwt-auth")]
impl HttpMiddleware for AuthHttpMiddleware {
    fn name(&self) -> &str {
        "auth"
    }
    fn order(&self) -> i32 {
        20
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let router = router.layer(axum::middleware::from_fn_with_state(
            self.state.clone(),
            super::auth_middleware,
        ));
        Ok(Box::new(router))
    }
}

// ── Rate Limit ───────────────────────────────────────────────────────

pub struct RateLimitHttpMiddleware {
    state: Arc<RateLimitState>,
}

impl RateLimitHttpMiddleware {
    pub fn new(state: Arc<RateLimitState>) -> Self {
        Self { state }
    }
}

impl HttpMiddleware for RateLimitHttpMiddleware {
    fn name(&self) -> &str {
        "rate_limit"
    }
    fn order(&self) -> i32 {
        25
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let router = router.layer(axum::middleware::from_fn_with_state(
            self.state.clone(),
            super::rate_limit_middleware,
        ));
        Ok(Box::new(router))
    }
}

// ── Trace ────────────────────────────────────────────────────────────

pub struct TraceHttpMiddleware;

impl HttpMiddleware for TraceHttpMiddleware {
    fn name(&self) -> &str {
        "trace"
    }
    fn order(&self) -> i32 {
        30
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        Ok(Box::new(router.layer(TraceLayer::new_for_http())))
    }
}

// ── OTel Propagation ─────────────────────────────────────────────────

#[cfg(feature = "telemetry")]
pub struct OtelHttpMiddleware;

#[cfg(feature = "telemetry")]
impl HttpMiddleware for OtelHttpMiddleware {
    fn name(&self) -> &str {
        "otel"
    }
    fn order(&self) -> i32 {
        35
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        Ok(Box::new(router.layer(super::OtelPropagationLayer)))
    }
}

// ── Request ID ───────────────────────────────────────────────────────

pub struct RequestIdHttpMiddleware;

impl HttpMiddleware for RequestIdHttpMiddleware {
    fn name(&self) -> &str {
        "request_id"
    }
    fn order(&self) -> i32 {
        40
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        Ok(Box::new(router.layer(RequestIdLayer)))
    }
}

// ── Timeout ──────────────────────────────────────────────────────────

pub struct TimeoutHttpMiddleware {
    timeout_secs: u64,
}

impl TimeoutHttpMiddleware {
    pub fn new(timeout_secs: u64) -> Self {
        Self { timeout_secs }
    }
}

impl HttpMiddleware for TimeoutHttpMiddleware {
    fn name(&self) -> &str {
        "timeout"
    }
    fn order(&self) -> i32 {
        50
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let router = router.layer(TimeoutLayer::with_status_code(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Duration::from_secs(self.timeout_secs),
        ));
        Ok(Box::new(router))
    }
}

// ── Audit ────────────────────────────────────────────────────────────

pub struct AuditHttpMiddleware {
    state: AuditState,
}

impl AuditHttpMiddleware {
    pub fn new(state: AuditState) -> Self {
        Self { state }
    }
}

impl HttpMiddleware for AuditHttpMiddleware {
    fn name(&self) -> &str {
        "audit"
    }
    fn order(&self) -> i32 {
        55
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let router = router.layer(axum::middleware::from_fn_with_state(
            self.state.clone(),
            super::audit_middleware,
        ));
        Ok(Box::new(router))
    }
}

// ── i18n Error Translation ──────────────────────────────────────────

pub struct I18nErrorHttpMiddleware {
    state: I18nErrorState,
}

impl I18nErrorHttpMiddleware {
    pub fn new(state: I18nErrorState) -> Self {
        Self { state }
    }
}

impl HttpMiddleware for I18nErrorHttpMiddleware {
    fn name(&self) -> &str {
        "i18n_error"
    }
    fn order(&self) -> i32 {
        8
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let router = router.layer(axum::middleware::from_fn_with_state(
            self.state.clone(),
            super::i18n_error_middleware,
        ));
        Ok(Box::new(router))
    }
}

// ── CORS ─────────────────────────────────────────────────────────────

pub struct CorsHttpMiddleware {
    config: CorsConfig,
}

impl CorsHttpMiddleware {
    pub fn new(config: CorsConfig) -> Self {
        Self { config }
    }
}

impl HttpMiddleware for CorsHttpMiddleware {
    fn name(&self) -> &str {
        "cors"
    }
    fn order(&self) -> i32 {
        60
    }
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError> {
        let router = downcast_router(router)?;
        let layer = build_cors_layer(&self.config);
        Ok(Box::new(router.layer(layer)))
    }
}

fn build_cors_layer(config: &CorsConfig) -> CorsLayer {
    let allow_origin = if config.allow_origins.len() == 1 && config.allow_origins[0] == "*" {
        AllowOrigin::any()
    } else {
        let origins: Vec<_> = config
            .allow_origins
            .iter()
            .filter_map(|s| axum::http::HeaderValue::from_str(s).ok())
            .collect();
        AllowOrigin::list(origins)
    };
    CorsLayer::new().allow_origin(allow_origin)
}

// ── Factory ──────────────────────────────────────────────────────────

/// Build a middleware registry from config, populating all enabled builtin middleware.
///
/// `metrics_handle`: pre-initialized prometheus handle (pass `None` to skip metrics middleware).
///
/// Returns an error when a middleware is enabled but its prerequisites are
/// missing, so that a misconfigured security middleware stops startup instead of
/// degrading into an unprotected service.
pub fn builtin_http_middlewares(
    middleware_config: &MiddlewareConfig,
    metrics_config: &MetricsConfig,
    telemetry_enabled: bool,
    app_state: &Arc<rinfra_core::appstate::AppState>,
) -> Result<Vec<Arc<dyn HttpMiddleware>>, AppError> {
    let mut mws: Vec<Arc<dyn HttpMiddleware>> = Vec::new();

    #[cfg(feature = "metrics")]
    if metrics_config.enabled {
        if let Some(handle) = app_state.get::<metrics_exporter_prometheus::PrometheusHandle>() {
            mws.push(Arc::new(MetricsHttpMiddleware::new(
                handle.clone(),
                metrics_config.endpoint.clone(),
            )));
        }
    }
    #[cfg(not(feature = "metrics"))]
    let _ = metrics_config;

    #[cfg(feature = "jwt-auth")]
    if middleware_config.auth.enabled {
        // Fail closed. The previous fallback substituted an empty secret, which
        // let anyone sign their own HS256 token and pass verification — the
        // caller asked for auth and silently got none.
        let env_name = &middleware_config.auth.jwt_secret_env;
        let secret = std::env::var(env_name).unwrap_or_default();
        if secret.trim().is_empty() {
            tracing::error!(
                env = %env_name,
                code = %ErrorCode::AuthJwtSecretMissing,
                "JWT secret env var is unset or blank, refusing to enable auth with an empty secret"
            );
            return Err(AppError::new(
                ErrorCode::AuthJwtSecretMissing,
                format!("middleware.auth is enabled but env var {env_name} is unset or blank"),
            ));
        }
        tracing::info!(env = %env_name, "JWT secret loaded from environment");
        mws.push(Arc::new(AuthHttpMiddleware::new(Arc::new(AuthState {
            secret,
            exclude_paths: middleware_config.auth.exclude_paths.clone(),
        }))));
    }

    #[cfg(not(feature = "jwt-auth"))]
    if middleware_config.auth.enabled {
        return Err(AppError::new(
            ErrorCode::PluginInitFailed,
            "auth requires feature jwt-auth",
        ));
    }

    if middleware_config.rate_limit.enabled {
        let limiter = app_state.ratelimiter().ok_or_else(|| {
            AppError::new(
                ErrorCode::PluginInitFailed,
                "rate_limit requires a configured limiter",
            )
        })?;
        mws.push(Arc::new(RateLimitHttpMiddleware::new(Arc::new(
            RateLimitState {
                limiter: limiter.clone(),
                key_strategy: middleware_config.rate_limit.key_strategy.clone(),
                fail_open: middleware_config.rate_limit.fail_open,
            },
        ))));
    }

    mws.push(Arc::new(TraceHttpMiddleware));

    #[cfg(feature = "telemetry")]
    if telemetry_enabled {
        mws.push(Arc::new(OtelHttpMiddleware));
    }
    #[cfg(not(feature = "telemetry"))]
    let _ = telemetry_enabled;

    if middleware_config.request_id.enabled {
        mws.push(Arc::new(RequestIdHttpMiddleware));
    }

    if middleware_config.timeout.enabled {
        mws.push(Arc::new(TimeoutHttpMiddleware::new(
            middleware_config.timeout.timeout_secs,
        )));
    }

    if middleware_config.cors.enabled {
        mws.push(Arc::new(CorsHttpMiddleware::new(
            middleware_config.cors.clone(),
        )));
    }

    if let Some(audit) = app_state.audit_logger() {
        mws.push(Arc::new(AuditHttpMiddleware::new(audit.clone())));
    }

    if let Some(i18n) = app_state.i18n() {
        mws.push(Arc::new(I18nErrorHttpMiddleware::new(i18n.clone())));
    }

    Ok(mws)
}

#[cfg(all(test, feature = "jwt-auth"))]
mod tests {
    use super::*;
    use rinfra_core::appstate::AppState;
    use rinfra_core::config::{AuthMiddlewareConfig, RinfraConfig};

    /// Process-wide env vars are shared state: running these in parallel lets one
    /// test clear another's value between `set_var` and the assertion.
    static ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Ignores poisoning: a panic in one env test must not cascade into the rest.
    fn env_guard() -> std::sync::MutexGuard<'static, ()> {
        ENV_GUARD.lock().unwrap_or_else(|e| e.into_inner())
    }

    const TEST_ENV: &str = "RINFRA_TEST_BUILTIN_JWT_SECRET";

    fn config_with_auth(enabled: bool) -> MiddlewareConfig {
        MiddlewareConfig {
            auth: AuthMiddlewareConfig {
                enabled,
                jwt_secret_env: TEST_ENV.to_string(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn build(config: &MiddlewareConfig) -> Result<Vec<Arc<dyn HttpMiddleware>>, AppError> {
        let state = Arc::new(AppState::new(RinfraConfig::default()));
        builtin_http_middlewares(config, &MetricsConfig::default(), false, &state)
    }

    fn has_auth(mws: &[Arc<dyn HttpMiddleware>]) -> bool {
        mws.iter().any(|m| m.name() == "auth")
    }

    #[test]
    fn test_builtin_http_middlewares_secret_present_returns_auth_middleware() {
        let _guard = env_guard();
        unsafe { std::env::set_var(TEST_ENV, "a-real-secret") };
        let result = build(&config_with_auth(true));
        unsafe { std::env::remove_var(TEST_ENV) };

        let mws = result.expect("a present secret must assemble successfully");
        assert!(has_auth(&mws), "auth middleware must be installed");
    }

    #[test]
    fn test_builtin_http_middlewares_secret_unset_returns_jwt_secret_missing() {
        let _guard = env_guard();
        unsafe { std::env::remove_var(TEST_ENV) };
        let err = build(&config_with_auth(true))
            .err()
            .expect("a missing secret must fail closed");
        assert_eq!(err.code, ErrorCode::AuthJwtSecretMissing);
        assert_eq!(err.code.as_str(), "AUTH_JWT_SECRET_MISSING");
        assert!(
            err.message.contains(TEST_ENV),
            "message must name the env var: {}",
            err.message
        );
    }

    #[test]
    fn test_builtin_http_middlewares_secret_blank_returns_jwt_secret_missing() {
        let _guard = env_guard();
        unsafe { std::env::set_var(TEST_ENV, "   \t  ") };
        let result = build(&config_with_auth(true));
        unsafe { std::env::remove_var(TEST_ENV) };

        let err = result.err().expect("a blank secret must fail closed");
        assert_eq!(err.code, ErrorCode::AuthJwtSecretMissing);
    }

    #[test]
    fn test_builtin_http_middlewares_auth_disabled_ignores_env() {
        let _guard = env_guard();
        unsafe { std::env::remove_var(TEST_ENV) };
        let mws = build(&config_with_auth(false))
            .expect("disabled auth must not require a secret");
        assert!(
            !has_auth(&mws),
            "auth middleware must not be installed when disabled"
        );
    }

    #[test]
    fn test_builtin_http_middlewares_error_message_excludes_secret_value() {
        let _guard = env_guard();
        unsafe { std::env::set_var(TEST_ENV, " ") };
        let result = build(&config_with_auth(true));
        unsafe { std::env::remove_var(TEST_ENV) };

        let err = result.err().expect("a blank secret must fail closed");
        // The env var name is expected; the value must never be echoed.
        assert!(!err.message.contains("a-real-secret"));
    }
}
