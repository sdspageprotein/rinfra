#![cfg(feature = "runtime")]

use async_trait::async_trait;
use rinfra_core::{AppError, ErrorCode, Plugin, PluginContext, PluginManifest};
use rinfra_plugins::{Application, config::load_from_str};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct External;
#[async_trait]
impl rinfra_core::NodeRegistry for External {
    async fn get_node(&self, _: &str) -> Result<Option<rinfra_core::NodeInfo>, AppError> {
        Ok(None)
    }
    async fn list_nodes(&self) -> Result<Vec<rinfra_core::NodeInfo>, AppError> {
        Ok(vec![])
    }
}

struct Discovery(PluginManifest);
#[async_trait]
impl Plugin for Discovery {
    fn manifest(&self) -> &PluginManifest {
        &self.0
    }
    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        ctx.set_node_registry(Arc::new(External));
        Ok(())
    }
}

#[tokio::test]
async fn external_registry_requires_a_provider_and_never_binds_a_cluster_port() {
    let cfg = load_from_str(
        r#"
plugins:
  log: {stdout: {enabled: false}}
  cluster: {mode: cluster, role: main, backend: external, main_address: "not-an-address"}
"#,
    )
    .unwrap();
    let missing = Application::builder().config(cfg.clone()).build().unwrap();
    let err = missing.run_until(async {}).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::ClusterBackendUnsupported);
    Application::builder()
        .config(cfg)
        .plugin(Box::new(Discovery(PluginManifest::new(
            "discovery",
            "1",
            "test",
        ))))
        .build()
        .unwrap()
        .run_until(async {})
        .await
        .unwrap();
}

#[tokio::test]
async fn shutdown_error_reaches_the_host_after_remaining_cleanup() {
    let released = Arc::new(AtomicUsize::new(0));
    let app = Application::builder()
        .provide_managed("first", released.clone(), |count| async move {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .provide_managed("writer", (), |_| async {
            Err(AppError::new(ErrorCode::Internal, "flush failed"))
        })
        .build()
        .unwrap();
    let err = app.run_until(async {}).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::PluginShutdownFailed);
    assert!(err.message.contains("flush failed"));
    assert_eq!(released.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_timeout_reaches_the_host() {
    let mut cfg = rinfra_core::RinfraConfig::default();
    cfg.runtime.shutdown.component_timeout_secs = 0;
    let app = Application::builder()
        .config(cfg)
        .provide_managed("writer", (), |_| std::future::pending())
        .build()
        .unwrap();
    let err = app.run_until(async {}).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::PluginShutdownTimeout);
}

#[cfg(feature = "http-server")]
mod http {
    use super::*;
    use axum::{Router, routing::get};
    use std::{net::SocketAddr, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct Routes(PluginManifest, Option<&'static str>);
    #[async_trait]
    impl Plugin for Routes {
        fn manifest(&self) -> &PluginManifest {
            &self.0
        }
        async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
            let router: Router = Router::new().route("/private", get(|| async { "private" }));
            match self.1 {
                Some(name) => ctx.add_router_for(name, router),
                None => ctx.add_router(router),
            }
            Ok(())
        }
    }

    fn plugin(name: Option<&'static str>) -> Box<dyn Plugin> {
        Box::new(Routes(PluginManifest::new("routes", "1", "test"), name))
    }

    async fn status(addr: SocketAddr, path: &str) -> u16 {
        tokio::time::timeout(Duration::from_secs(3), async {
            let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
            socket
                .write_all(
                    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).await.unwrap();
            response.split_whitespace().nth(1).unwrap().parse().unwrap()
        })
        .await
        .unwrap()
    }

    fn config() -> rinfra_core::RinfraConfig {
        load_from_str(
            r#"
plugins:
  log: {stdout: {enabled: false}}
  net:
    listeners:
      - {name: public, protocol: http, bind: '127.0.0.1:0'}
      - {name: internal, protocol: http, bind: '127.0.0.1:0'}
  health: {listeners: [internal], path: /ping, liveness_path: /live, readiness_path: /ready}
"#,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn route_conflicts_release_resources_and_preserve_the_startup_error() {
        // Basic health, readiness, and a plugin route use different registration paths.
        for path in ["/ping", "/ready", "/private"] {
            let released = Arc::new(AtomicUsize::new(0));
            let app = Application::builder()
                .config(config())
                .provide_managed("writer", released.clone(), |count| async move {
                    tokio::task::yield_now().await;
                    count.fetch_add(1, Ordering::SeqCst);
                    Err(AppError::new(ErrorCode::Internal, "flush failed"))
                })
                .http_router("internal", move |_| {
                    Router::new().route(path, get(|| async {}))
                })
                .plugin(plugin(Some("internal")))
                .build()
                .unwrap();
            let err = app.run_until(async {}).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::ServerStartFailed);
            assert!(err.message.contains("internal") && err.message.contains(path));
            assert_eq!(released.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn rejects_ambiguous_or_unknown_plugin_routes_during_start() {
        for target in [None, Some("missing")] {
            let app = Application::builder()
                .config(config())
                .plugin(plugin(target))
                .build()
                .unwrap();
            let err = app.run_until(async {}).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
        }
    }

    #[tokio::test]
    async fn listener_order_never_selects_plugin_routes_or_health_endpoints() {
        for (enabled, reverse) in [(true, false), (true, true), (false, false)] {
            let mut cfg = config();
            let public = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let internal = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let a = public.local_addr().unwrap();
            let b = internal.local_addr().unwrap();
            cfg.plugins.net.listeners[0].bind = a.to_string();
            cfg.plugins.net.listeners[1].bind = b.to_string();
            if reverse {
                cfg.plugins.net.listeners.reverse();
            }
            cfg.plugins.health.enabled = enabled;
            let app = Application::builder()
                .config(cfg)
                .provide("host", 42_u64)
                .http_router("public", |state| {
                    assert_eq!(state.get_named::<u64>("host"), Some(&42));
                    Router::new()
                        .route("/health", get(|| async { axum::http::StatusCode::CREATED }))
                })
                .map_http_router("internal", |r| {
                    r.route(
                        "/host",
                        get(|axum::Extension(value): axum::Extension<String>| async move { value }),
                    )
                    .layer(axum::Extension("from host".to_owned()))
                })
                .plugin(plugin(Some("internal")))
                .build()
                .unwrap();
            drop((public, internal));
            app.run_until(async {
                assert_eq!(status(a, "/health").await, 201);
                assert_eq!(status(b, "/health").await, 404);
                for path in ["/private", "/host"] {
                    assert_eq!(status(a, path).await, 404);
                    assert_eq!(status(b, path).await, 200);
                }
                for path in ["/ping", "/live", "/ready"] {
                    assert_eq!(status(a, path).await, 404);
                    assert_eq!(status(b, path).await, if enabled { 200 } else { 404 });
                }
            })
            .await
            .unwrap();
        }
    }
}
