pub mod auth;
mod extensions;
mod routes;

use std::path::Path;
use std::sync::Arc;

use axum::Router;
use rinfra_core::appstate::AppState;
use rinfra_core::error::{AppError, ErrorCode};
use tower_http::services::{ServeDir, ServeFile};

pub use auth::{AdminAuthLayer, AdminRole, AdminTokenInfo, AdminTokenRecord, AdminTokenStore};
pub use extensions::MenuEntry;

/// Backward-compatible entry point. Equivalent to `AdminBuilder::new(static_dir).build(state)`.
pub fn admin_router(static_dir: &str, state: Arc<AppState>) -> Router {
    AdminBuilder::new(static_dir).build(state)
}

/// Builder for constructing an extensible admin router.
///
/// # Example
/// ```ignore
/// use rinfra_admin::{AdminBuilder, MenuEntry};
///
/// AdminBuilder::new("frontend/dist")
///     .route(my_game_admin_routes())
///     .menu(MenuEntry {
///         path: "/game/status".into(),
///         name: "Game Status".into(),
///         icon: "◈".into(),
///         category: "game".into(),
///         data_url: "/api/admin/game/status".into(),
///     })
///     .build(state)
/// ```
pub struct AdminBuilder {
    static_dir: String,
    extra_routes: Vec<Router<Arc<AppState>>>,
    menu_entries: Vec<MenuEntry>,
    token_store: Option<Arc<AdminTokenStore>>,
    auth_exclude_paths: Vec<String>,
}

impl AdminBuilder {
    pub fn new(static_dir: &str) -> Self {
        Self {
            static_dir: static_dir.to_string(),
            extra_routes: Vec::new(),
            menu_entries: Vec::new(),
            token_store: None,
            auth_exclude_paths: Vec::new(),
        }
    }

    /// Inject business-defined admin API routes.
    pub fn route(mut self, router: Router<Arc<AppState>>) -> Self {
        self.extra_routes.push(router);
        self
    }

    /// Declare a menu entry for the admin frontend sidebar.
    pub fn menu(mut self, entry: MenuEntry) -> Self {
        self.menu_entries.push(entry);
        self
    }

    /// Enable admin token authentication with a pre-bootstrapped store.
    pub fn with_auth(
        mut self,
        store: Arc<AdminTokenStore>,
        exclude_paths: Vec<String>,
    ) -> Self {
        self.token_store = Some(store);
        self.auth_exclude_paths = exclude_paths;
        self
    }

    /// Enable admin auth from config — bootstraps the token store automatically.
    /// Generates a root token on first run (printed to stderr).
    ///
    /// Fails closed: when `config.enabled` is true but the token store cannot be
    /// bootstrapped, this returns an error instead of quietly leaving
    /// `token_store` as `None`, which would publish every `/api/admin` route
    /// (including `/config` and `/tokens`) without authentication.
    pub fn with_auth_config(
        self,
        config: &rinfra_core::config::AdminAuthConfig,
    ) -> Result<Self, AppError> {
        // An explicitly disabled auth is a valid configuration: do not inspect
        // any precondition and do not refuse to start.
        if !config.enabled {
            return Ok(self);
        }
        match auth::bootstrap_admin_auth(config) {
            Ok(store) => Ok(self.with_auth(store, config.exclude_paths.clone())),
            Err(reason) => {
                tracing::error!(
                    error = %reason,
                    code = %ErrorCode::AdminAuthBootstrapFailed,
                    "admin auth bootstrap failed, refusing to serve admin API without auth"
                );
                Err(AppError::new(
                    ErrorCode::AdminAuthBootstrapFailed,
                    format!("admin auth bootstrap failed: {reason}"),
                ))
            }
        }
    }

    /// Build the final admin `Router`.
    pub fn build(self, state: Arc<AppState>) -> Router {
        let mut api = routes::admin_routes();

        if let Some(ref store) = self.token_store {
            let audit = state.audit_logger().cloned();
            let token_routes = routes::token_management_routes(store.clone(), audit);
            api = api.merge(token_routes);
        }

        for extra in self.extra_routes {
            api = api.merge(extra);
        }

        let ext_count = self.menu_entries.len();
        let ext_router = extensions::extensions_route(self.menu_entries);

        let mut router = Router::new()
            .nest("/api/admin", api.with_state(state.clone()))
            .merge(Router::new().nest("/api/admin", ext_router));

        if let Some(store) = self.token_store {
            let mut auth_layer = AdminAuthLayer::new(store, self.auth_exclude_paths);
            if let Some(audit) = state.audit_logger() {
                auth_layer = auth_layer.with_audit(audit.clone());
            }
            router = router.layer(auth_layer);
        }

        let dir = Path::new(&self.static_dir);
        if dir.is_dir() {
            tracing::info!(path = %dir.display(), "serving admin frontend from disk");
            let index = dir.join("index.html");
            let serve = ServeDir::new(dir).fallback(ServeFile::new(index));
            router = router.nest_service("/admin", serve);
        } else {
            tracing::warn!(path = %dir.display(), "admin frontend directory not found, API-only mode");
        }

        if ext_count > 0 {
            tracing::info!(count = ext_count, "admin extensions registered");
        }

        router
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::config::RinfraConfig;

    #[test]
    fn test_admin_builder_default() {
        let state = Arc::new(AppState::new(RinfraConfig::default()));
        let _router = AdminBuilder::new("nonexistent").build(state);
    }

    #[test]
    fn test_admin_builder_with_menu() {
        let state = Arc::new(AppState::new(RinfraConfig::default()));
        let _router = AdminBuilder::new("nonexistent")
            .menu(MenuEntry {
                path: "/test".into(),
                name: "Test".into(),
                icon: "T".into(),
                category: "test".into(),
                data_url: "/api/admin/test".into(),
            })
            .build(state);
    }

    #[test]
    fn test_admin_router_backward_compat() {
        let state = Arc::new(AppState::new(RinfraConfig::default()));
        let _router = admin_router("nonexistent", state);
    }

    fn auth_config(enabled: bool, token_file: &str) -> rinfra_core::config::AdminAuthConfig {
        rinfra_core::config::AdminAuthConfig {
            enabled,
            token_file: token_file.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn test_with_auth_config_disabled_returns_ok_without_token_store() {
        let builder = AdminBuilder::new("nonexistent")
            .with_auth_config(&auth_config(false, "/definitely/not/writable/tokens.json"))
            .expect("disabled auth must not fail the build");
        assert!(
            builder.token_store.is_none(),
            "disabled auth must not bootstrap a token store"
        );
    }

    #[test]
    fn test_with_auth_config_unwritable_token_file_returns_bootstrap_failed() {
        // A directory path standing in for the token file makes every write
        // attempt fail on both Windows and unix-likes.
        let dir = std::env::temp_dir().join(format!("adminauth_bootstrap_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let err = match AdminBuilder::new("nonexistent")
            .with_auth_config(&auth_config(true, dir.to_str().unwrap()))
        {
            Ok(_) => panic!("unwritable token file must fail closed"),
            Err(e) => e,
        };
        assert_eq!(err.code, ErrorCode::AdminAuthBootstrapFailed);
        assert_eq!(err.code.as_str(), "ADMIN_AUTH_BOOTSTRAP_FAILED");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_with_auth_config_failure_message_excludes_token_plaintext() {
        // The fixture path must not itself contain a token prefix, otherwise the
        // assertion below would match the path instead of a real leak.
        let dir = std::env::temp_dir().join(format!("adminauth_secret_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let err = match AdminBuilder::new("nonexistent")
            .with_auth_config(&auth_config(true, dir.to_str().unwrap()))
        {
            Ok(_) => panic!("unwritable token file must fail closed"),
            Err(e) => e,
        };
        assert!(
            !err.message.contains("rinfra_root_"),
            "error message must never carry token plaintext: {}",
            err.message
        );
        assert!(
            !err.message.contains("rinfra_admin_"),
            "error message must never carry token plaintext: {}",
            err.message
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
