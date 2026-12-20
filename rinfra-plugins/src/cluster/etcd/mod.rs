//! etcd-backed service discovery.
//!
//! Registration and liveness rest on an etcd lease per node; discovery reads a
//! process-local mirror kept current by a prefix watch. The main node therefore
//! stops being the source of truth for discovery — it keeps serving the TCP
//! protocol as a stateless gateway, so the language SDKs need no changes.
//!
//! The whole module is gated on the `cluster-etcd` feature: a build that does not
//! ask for etcd must not pay for the dependency.

mod keyspace;
mod lease;
mod mirror;
mod ops;
mod sync;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rinfra_core::cluster::{
    ClusterBackend, ClusterBackendReporter, ClusterBackendStatus, DiscoveryFilter, NodeInfo,
    NodeRegistry, NodeStatus, NodeStatusWriter, NodeWatch, RegistrationHandle, ServiceRegistrar,
};
use rinfra_core::config::EtcdClusterConfig;
use rinfra_core::error::AppError;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use keyspace::{normalize_namespace, nodes_prefix};
use lease::LeaseCoordinator;
use mirror::NodeMirror;
use ops::{EtcdClientOps, EtcdOps};
use sync::MirrorSync;

/// First step of every retry backoff in this module.
const RETRY_BASE: Duration = Duration::from_secs(1);

/// Ceiling for retry backoff. Beyond half a minute the delay stops helping and
/// only lengthens the outage as observed by callers.
const RETRY_MAX: Duration = Duration::from_secs(30);

/// Exponential backoff for `attempt` consecutive failures, starting at
/// [`RETRY_BASE`] and capped at [`RETRY_MAX`].
pub(crate) fn retry_delay(attempt: u32) -> Duration {
    backoff_from(RETRY_BASE, attempt)
}

/// Backoff with an explicit first step, so tests can compress the schedule.
pub(crate) fn backoff_from(base: Duration, attempt: u32) -> Duration {
    // Shift is clamped before use: an unbounded failure counter would otherwise
    // overflow the multiplier and wrap the delay back down to something tiny.
    let steps = attempt.saturating_sub(1).min(16);
    let factor = 1u32 << steps;
    base.checked_mul(factor).unwrap_or(RETRY_MAX).min(RETRY_MAX)
}

/// Read and write access to the cluster's node set, backed by etcd.
pub struct EtcdRegistry {
    mirror: Arc<NodeMirror>,
    leases: Arc<LeaseCoordinator>,
    sync: Arc<MirrorSync>,
    namespace: String,
    endpoints: Vec<String>,
    lease_ttl_secs: i64,
    /// Revision of the snapshot taken during [`EtcdRegistry::connect`], used as
    /// the watch's starting point.
    initial_revision: i64,
    /// Guards against a second [`EtcdRegistry::spawn_background`] call starting a
    /// duplicate pair of tasks.
    background_started: AtomicBool,
}

impl EtcdRegistry {
    /// Connects to etcd and performs the first full sync.
    ///
    /// Both steps must succeed for startup to continue. Starting with an empty
    /// mirror would make this node report itself healthy to the orchestrator
    /// while discovering nothing at all, which is harder to diagnose than a
    /// refused start.
    pub async fn connect(config: &EtcdClusterConfig) -> Result<Arc<Self>, AppError> {
        let ops = Arc::new(EtcdClientOps::connect(config).await?);
        Self::with_ops(ops, config).await
    }

    /// Assembles a registry over an existing [`EtcdOps`], for tests and for reuse
    /// of one connection by several components.
    async fn with_ops(ops: Arc<dyn EtcdOps>, config: &EtcdClusterConfig) -> Result<Arc<Self>, AppError> {
        let namespace = normalize_namespace(&config.namespace);
        let prefix = nodes_prefix(&namespace);
        let mirror = Arc::new(NodeMirror::new());
        let sync = Arc::new(MirrorSync::new(ops.clone(), &prefix, mirror.clone()));

        let initial_revision = sync.full_sync().await?;

        let leases = Arc::new(LeaseCoordinator::new(ops, &namespace, config.lease_ttl_secs));

        info!(
            backend = ClusterBackend::Etcd.as_str(),
            namespace = %namespace,
            endpoints = %config.endpoints.join(","),
            lease_ttl_secs = config.lease_ttl_secs,
            revision = initial_revision,
            "etcd cluster backend ready"
        );

        Ok(Arc::new(Self {
            mirror,
            leases,
            sync,
            namespace,
            endpoints: config.endpoints.clone(),
            lease_ttl_secs: config.lease_ttl_secs,
            initial_revision,
            background_started: AtomicBool::new(false),
        }))
    }

    /// Starts the lease keep-alive and the watch loop, both tied to `shutdown`.
    ///
    /// Kept separate from [`EtcdRegistry::connect`] so a caller can register its
    /// own node first and have the very first keep-alive already cover it.
    pub fn spawn_background(self: Arc<Self>, shutdown: CancellationToken) {
        if self.background_started.swap(true, Ordering::SeqCst) {
            warn!("etcd background tasks already running; ignoring duplicate start");
            return;
        }
        self.leases.clone().spawn_keep_alive(shutdown.clone());
        self.sync.clone().spawn(shutdown, self.initial_revision);
    }

    /// Backend health for `GET /api/admin/cluster/backend` and the health check.
    ///
    /// `healthy` mirrors freshness rather than being probed on demand: the watch
    /// loop is already the most sensitive detector of a broken connection this
    /// process has, and an extra request would only add a second opinion that can
    /// disagree with it.
    pub fn status(&self) -> ClusterBackendStatus {
        let stale = self.mirror.is_stale();
        ClusterBackendStatus {
            backend: ClusterBackend::Etcd.as_str().to_string(),
            healthy: !stale,
            stale,
            endpoints: Some(self.endpoints.clone()),
            namespace: Some(self.namespace.clone()),
            lease_ttl_secs: Some(self.lease_ttl_secs),
            last_sync_unix_ms: Some(self.mirror.last_sync_unix_ms()),
        }
    }

    /// Node ids whose leases this process owns, needed by the shutdown hook to
    /// drain and revoke exactly what it registered.
    pub async fn owned_node_ids(&self) -> Vec<String> {
        self.leases.owned_node_ids().await
    }

    pub(crate) async fn registrations(&self) -> Vec<RegistrationHandle> {
        self.leases.registrations().await
    }

    /// Revokes every lease this process owns.
    ///
    /// Used on graceful shutdown so peers see the node disappear immediately
    /// instead of waiting out the lease TTL. Failures are reported per node and
    /// do not stop the remaining revocations: shutdown must not stall on an etcd
    /// that is already gone.
    pub async fn revoke_all(&self) {
        for handle in self.registrations().await {
            if let Err(e) = self.leases.release(&handle).await {
                warn!(
                    node_id = %handle.node_id,
                    error_code = %e.code,
                    error = %e.message,
                    "failed to revoke etcd lease during shutdown"
                );
            }
        }
    }
}

#[async_trait]
impl NodeRegistry for EtcdRegistry {
    async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError> {
        Ok(self.mirror.get_node(node_id).await)
    }

    async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError> {
        Ok(self.mirror.list_nodes().await)
    }

    /// Serves from the mirror, including while etcd is unreachable.
    ///
    /// Reporting a discovery failure during an etcd outage would turn a registry
    /// hiccup into a cluster-wide one. The staleness of the answer is exposed
    /// through [`EtcdRegistry::status`] instead of by failing the call.
    async fn discover(&self, filter: &DiscoveryFilter) -> Result<Vec<NodeInfo>, AppError> {
        Ok(self.mirror.discover(filter).await)
    }

    fn watch(&self) -> Option<NodeWatch> {
        Some(self.mirror.subscribe())
    }
}

#[async_trait]
impl NodeStatusWriter for EtcdRegistry {
    async fn set_node_status(&self, node_id: &str, status: NodeStatus) -> Result<(), AppError> {
        self.leases.set_status(node_id, status).await
    }
}

#[async_trait]
impl ServiceRegistrar for EtcdRegistry {
    async fn register(&self, node: &NodeInfo) -> Result<RegistrationHandle, AppError> {
        self.leases.register(node).await
    }

    async fn keep_alive(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.leases.keep_alive(handle).await
    }

    async fn set_registration_status(
        &self,
        handle: &RegistrationHandle,
        status: NodeStatus,
    ) -> Result<(), AppError> {
        self.leases.set_owned_status(handle, status).await
    }

    async fn deregister_registration(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.leases.release(handle).await
    }

    async fn on_registration_lost(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.leases.release(handle).await
    }

    async fn on_connection_lost(&self, node_id: &str) -> Result<(), AppError> {
        if let Some(handle) = self
            .registrations()
            .await
            .into_iter()
            .find(|h| h.node_id == node_id)
        {
            self.leases.release(&handle).await?;
        }
        Ok(())
    }

    async fn deregister(&self, node_id: &str) -> Result<(), AppError> {
        self.leases.deregister(node_id).await
    }
}

impl ClusterBackendReporter for EtcdRegistry {
    fn backend_status(&self) -> ClusterBackendStatus {
        self.status()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ops::FakeEtcdOps;
    use rinfra_core::cluster::NodeRole;
    use rinfra_core::error::ErrorCode;
    use std::collections::HashMap;

    fn config() -> EtcdClusterConfig {
        EtcdClusterConfig {
            endpoints: vec!["http://127.0.0.1:2379".to_string()],
            namespace: "/rinfra".to_string(),
            lease_ttl_secs: 15,
            connect_timeout_secs: 5,
            username: String::new(),
            password: String::new(),
            tls: Default::default(),
        }
    }

    fn node(id: &str) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            status: NodeStatus::Online,
            last_seen_unix_ms: 0,
        }
    }

    async fn registry(ops: Arc<FakeEtcdOps>) -> Arc<EtcdRegistry> {
        EtcdRegistry::with_ops(ops, &config()).await.unwrap()
    }

    #[tokio::test]
    async fn test_registry_connect_with_empty_endpoints_returns_unreachable() {
        let mut config = config();
        config.endpoints.clear();

        let err = EtcdRegistry::connect(&config)
            .await
            .err()
            .expect("empty endpoints must be rejected");

        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
        assert!(err.message.contains("endpoints must not be empty"));
    }

    #[tokio::test]
    async fn test_registry_connect_failing_initial_sync_returns_error() {
        let ops = Arc::new(FakeEtcdOps::new());
        ops.fail_next("get_prefix", ErrorCode::ClusterEtcdUnreachable, "etcd down");

        let err = EtcdRegistry::with_ops(ops, &config())
            .await
            .err()
            .expect("a failing initial sync must abort startup");

        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
    }

    #[tokio::test]
    async fn test_registry_register_then_discover_sees_the_node() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops.clone()).await;

        let handle = registry.register(&node("w1")).await.unwrap();
        assert!(handle.liveness_token > 0);

        // Registration writes to etcd; the mirror only learns via the watch, so a
        // resync stands in for it here.
        registry.sync.full_sync().await.unwrap();
        let found = registry.discover(&DiscoveryFilter::default()).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "w1");
    }

    #[tokio::test]
    async fn test_registry_discover_reads_mirror_without_etcd_call() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops.clone()).await;
        let calls_after_setup = ops.call_count("get_prefix");

        registry.discover(&DiscoveryFilter::default()).await.unwrap();
        registry.list_nodes().await.unwrap();
        registry.get_node("anything").await.unwrap();

        assert_eq!(
            ops.call_count("get_prefix"),
            calls_after_setup,
            "reads must not touch etcd"
        );
        assert_eq!(ops.call_count("get"), 0);
    }

    #[tokio::test]
    async fn test_registry_set_node_status_missing_node_returns_not_found() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops).await;

        let err = registry
            .set_node_status("ghost", NodeStatus::Draining)
            .await
            .unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterNodeNotFound);
        assert!(err.message.contains("ghost"));
    }

    #[tokio::test]
    async fn test_registry_set_node_status_reuses_existing_lease() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops.clone()).await;
        let handle = registry.register(&node("w1")).await.unwrap();

        registry
            .set_node_status("w1", NodeStatus::Draining)
            .await
            .unwrap();

        assert_eq!(
            ops.lease_of("/rinfra/nodes/w1"),
            Some(handle.liveness_token),
            "the entry must stay ephemeral under its original lease"
        );
    }

    #[tokio::test]
    async fn test_registry_watch_returns_a_channel() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops).await;

        assert!(
            registry.watch().is_some(),
            "etcd pushes changes, so callers must not have to poll"
        );
    }

    #[tokio::test]
    async fn test_registry_status_omits_credentials() {
        let ops = Arc::new(FakeEtcdOps::new());
        let mut config = config();
        config.username = "root".to_string();
        config.password = "s3cret".to_string();
        let registry = EtcdRegistry::with_ops(ops, &config).await.unwrap();

        let status = registry.status();
        let json = serde_json::to_string(&status).unwrap();

        assert!(!json.contains("root"), "username must not be exposed");
        assert!(!json.contains("s3cret"), "password must not be exposed");
        assert_eq!(status.backend, "etcd");
        assert!(status.healthy);
        assert!(!status.stale);
        assert_eq!(status.namespace.as_deref(), Some("/rinfra"));
        assert_eq!(status.lease_ttl_secs, Some(15));
    }

    #[tokio::test]
    async fn test_registry_status_reports_stale_after_degradation() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops).await;
        assert!(registry.status().healthy);

        registry.mirror.mark_stale("etcd unreachable").await;

        let status = registry.status();
        assert!(status.stale);
        assert!(!status.healthy, "a stale view must not report as healthy");
    }

    #[tokio::test]
    async fn test_registry_revoke_all_removes_every_owned_entry() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops.clone()).await;
        registry.register(&node("w1")).await.unwrap();
        registry.register(&node("w2")).await.unwrap();

        registry.revoke_all().await;

        assert!(!ops.contains_key("/rinfra/nodes/w1"));
        assert!(!ops.contains_key("/rinfra/nodes/w2"));
        assert!(registry.owned_node_ids().await.is_empty());
    }

    #[tokio::test]
    async fn test_registry_deregister_unknown_node_does_not_error() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops).await;

        // Deleting an absent key is a no-op in etcd, and an operator evicting an
        // already-gone node should not see a failure.
        registry.deregister("ghost").await.unwrap();
    }

    #[tokio::test]
    async fn test_spawn_background_twice_starts_tasks_once() {
        let ops = Arc::new(FakeEtcdOps::new());
        let registry = registry(ops.clone()).await;
        let shutdown = CancellationToken::new();

        registry.clone().spawn_background(shutdown.clone());
        registry.clone().spawn_background(shutdown.clone());

        // Give the watch task a chance to start; exactly one must exist.
        for _ in 0..100 {
            if ops.call_count("watch_prefix") >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(ops.call_count("watch_prefix"), 1);
        shutdown.cancel();
    }

    #[test]
    fn test_retry_delay_grows_then_saturates_at_the_ceiling() {
        assert_eq!(retry_delay(1), RETRY_BASE);
        assert_eq!(retry_delay(2), Duration::from_secs(2));
        assert_eq!(retry_delay(3), Duration::from_secs(4));
        assert_eq!(retry_delay(6), Duration::from_secs(32).min(RETRY_MAX));
        // A long outage must not wrap the delay back to a busy loop.
        assert_eq!(retry_delay(u32::MAX), RETRY_MAX);
        assert_eq!(retry_delay(0), RETRY_BASE);
    }

    #[test]
    fn test_backoff_from_respects_a_custom_first_step() {
        let base = Duration::from_millis(20);
        assert_eq!(backoff_from(base, 1), base);
        assert_eq!(backoff_from(base, 3), Duration::from_millis(80));
        assert_eq!(backoff_from(base, u32::MAX), RETRY_MAX);
    }
}