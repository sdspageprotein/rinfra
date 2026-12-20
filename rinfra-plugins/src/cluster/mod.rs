pub mod codec;
pub mod connection;
#[cfg(feature = "cluster-etcd")]
pub mod etcd;
pub mod registry;
pub mod server;

pub use connection::{CachedNodeList, ClusterConnection, ConnectionHandle, ConnectionState};
#[cfg(feature = "cluster-etcd")]
pub use etcd::EtcdRegistry;
pub use registry::ConnectedRegistry;
pub use server::ClusterServer;

/// Hostname used when advertising local listeners to peer nodes.
pub fn local_hostname() -> Option<String> {
    hostname::get().ok()?.into_string().ok()
}
