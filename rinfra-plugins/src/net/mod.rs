#[cfg(feature = "http-server")]
mod http;
#[cfg(feature = "http-server")]
pub mod middleware;
#[cfg(feature = "tcp-server")]
pub mod tcp;
#[cfg(feature = "tcp-server")]
pub mod tcp_middleware;
#[cfg(feature = "http-server")]
mod ws;

#[cfg(feature = "http-server")]
pub use self::http::HttpServer;
#[cfg(all(feature = "runtime", feature = "http-server"))]
pub(crate) use self::http::HttpTasks;
#[cfg(feature = "http-server")]
pub use self::middleware::RequestIdLayer;
#[cfg(feature = "tcp-server")]
pub use self::tcp::TcpServer;
#[cfg(feature = "tcp-server")]
pub use self::tcp_middleware::AuditTcpMiddleware;
#[cfg(feature = "http-server")]
pub use self::ws::{WsTracker, ws_upgrade_handler};
