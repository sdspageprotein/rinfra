use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rinfra_core::cluster::{
    now_unix_ms, Endpoint, NodeInfo, NodeRegistry, NodeRole, NodeStatus, NodeStatusWriter,
    RegistrationHandle, ServiceRegistrar,
};
use rinfra_core::error::{AppError, ErrorCode};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

/// Lower and upper bounds for the reaper's scan interval.
const MIN_REAP_INTERVAL: Duration = Duration::from_secs(1);
const MAX_REAP_INTERVAL: Duration = Duration::from_secs(10);

/// Internal bookkeeping wrapper around the wire-shaped `NodeInfo`.
///
/// Eviction state lives here rather than on `NodeInfo` for two reasons: it must
/// not leak into the cluster protocol, and it needs a monotonic `Instant`, which
/// is not serializable.
struct NodeEntry {
    info: NodeInfo,
    /// Monotonic instant at which the node entered `Offline`. `None` while the
    /// node is `Online` or `Draining`.
    offline_since: Option<Instant>,
}

/// Main-side node registry backed by active TCP connections.
pub struct ConnectedRegistry {
    nodes: RwLock<HashMap<String, NodeEntry>>,
    offline_ttl: Duration,
}

impl ConnectedRegistry {
    pub fn new(offline_ttl_secs: u64) -> Self {
        Self {
            nodes: RwLock::new(HashMap::new()),
            offline_ttl: Duration::from_secs(offline_ttl_secs),
        }
    }

    /// Registers a node, or revives an existing entry with the same id.
    ///
    /// Reviving resets the status to `Online` and clears `offline_since`, so a
    /// node that reconnects before being evicted reappears in `discover()`.
    pub async fn register(
        &self,
        node_id: String,
        role: NodeRole,
        endpoints: Vec<Endpoint>,
        metadata: HashMap<String, String>,
    ) {
        let mut nodes = self.nodes.write().await;
        let revived = nodes
            .get(&node_id)
            .map(|e| e.info.status != NodeStatus::Online)
            .unwrap_or(false);

        let info = NodeInfo {
            id: node_id.clone(),
            role,
            endpoints,
            metadata,
            status: NodeStatus::Online,
            last_seen_unix_ms: now_unix_ms(),
        };
        nodes.insert(
            node_id.clone(),
            NodeEntry {
                info,
                offline_since: None,
            },
        );
        drop(nodes);

        info!(node_id = %node_id, role = ?role, revived, "node registered");
    }

    pub async fn unregister(&self, node_id: &str) {
        if self.nodes.write().await.remove(node_id).is_some() {
            info!(node_id = %node_id, "node unregistered");
        }
    }

    /// Updates a node's status.
    ///
    /// Returns `CLUSTER_NODE_NOT_FOUND` when the node is absent, so callers can
    /// surface a 404 rather than silently succeeding.
    pub async fn set_status(&self, node_id: &str, status: NodeStatus) -> Result<(), AppError> {
        let from = {
            let mut nodes = self.nodes.write().await;
            let entry = nodes.get_mut(node_id).ok_or_else(|| {
                AppError::new(
                    ErrorCode::ClusterNodeNotFound,
                    format!("node {node_id} is not present in registry"),
                )
            })?;

            let from = entry.info.status;
            entry.info.status = status;
            if status == NodeStatus::Offline {
                // Keep an existing timestamp so repeated calls cannot postpone eviction.
                entry.offline_since.get_or_insert_with(Instant::now);
            } else {
                entry.offline_since = None;
            }
            from
        };

        info!(node_id = %node_id, from = from.as_str(), to = status.as_str(), "node status updated");
        Ok(())
    }

    /// Refreshes the display-only `last_seen_unix_ms` timestamp.
    pub async fn touch(&self, node_id: &str) {
        if let Some(entry) = self.nodes.write().await.get_mut(node_id) {
            entry.info.last_seen_unix_ms = now_unix_ms();
            debug!(node_id = %node_id, "node touched");
        }
    }

    /// Marks a node `Offline` and stamps the monotonic eviction clock.
    ///
    /// With `offline_ttl == 0` the entry is removed outright, skipping the
    /// `Offline` intermediate state entirely.
    pub async fn mark_offline(&self, node_id: &str) {
        if self.offline_ttl.is_zero() {
            if self.nodes.write().await.remove(node_id).is_some() {
                info!(node_id = %node_id, "node removed on disconnect (offline_ttl_secs = 0)");
            }
            return;
        }

        let marked = {
            let mut nodes = self.nodes.write().await;
            match nodes.get_mut(node_id) {
                Some(entry) => {
                    entry.info.status = NodeStatus::Offline;
                    entry.offline_since.get_or_insert_with(Instant::now);
                    true
                }
                None => false,
            }
        };
        if marked {
            info!(node_id = %node_id, "node marked offline");
        }
    }

    /// Evicts entries that have been `Offline` for longer than `offline_ttl`.
    /// Returns the number of evicted entries.
    pub async fn reap_offline(&self) -> usize {
        self.reap_offline_at(Instant::now()).await
    }

    /// Eviction with an injectable clock reading so tests can advance time
    /// without sleeping. Judgement uses `Instant`, which makes the result immune
    /// to wall-clock jumps from NTP corrections.
    async fn reap_offline_at(&self, now: Instant) -> usize {
        let mut evicted = Vec::new();
        {
            let mut nodes = self.nodes.write().await;
            nodes.retain(|node_id, entry| {
                let Some(offline_since) = entry.offline_since else {
                    return true;
                };
                if entry.info.status != NodeStatus::Offline {
                    return true;
                }
                let offline_for = now.saturating_duration_since(offline_since);
                if offline_for >= self.offline_ttl {
                    evicted.push((node_id.clone(), offline_for));
                    false
                } else {
                    true
                }
            });
        }

        // Only log when something actually happened; the reaper runs on a timer
        // and would otherwise flood the log with empty scans.
        for (node_id, offline_for) in &evicted {
            info!(
                node_id = %node_id,
                offline_duration_secs = offline_for.as_secs(),
                "evicted offline node"
            );
        }
        if !evicted.is_empty() {
            info!(evicted = evicted.len(), "offline node reap completed");
        }
        evicted.len()
    }

    /// Spawns the periodic reaper task.
    ///
    /// No task is spawned when `offline_ttl == 0`, because `mark_offline()`
    /// already removes entries synchronously in that mode.
    pub fn spawn_reaper(self: Arc<Self>, shutdown: CancellationToken) {
        if self.offline_ttl.is_zero() {
            debug!("offline node reaper not started (offline_ttl_secs = 0)");
            return;
        }

        let period = reaper_interval(self.offline_ttl);
        info!(
            interval_secs = period.as_secs(),
            offline_ttl_secs = self.offline_ttl.as_secs(),
            "starting offline node reaper"
        );

        tokio::spawn(async move {
            let mut timer = tokio::time::interval(period);
            timer.tick().await; // first tick completes immediately
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        debug!("offline node reaper stopped");
                        return;
                    }
                    _ = timer.tick() => {
                        self.reap_offline().await;
                    }
                }
            }
        });
    }
}

/// Scan interval for the reaper: a quarter of the TTL, clamped to
/// `[1s, 10s]`. This trades eviction latency against pointless empty scans.
fn reaper_interval(offline_ttl: Duration) -> Duration {
    (offline_ttl / 4).clamp(MIN_REAP_INTERVAL, MAX_REAP_INTERVAL)
}

#[async_trait]
impl NodeRegistry for ConnectedRegistry {
    async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError> {
        Ok(self.nodes.read().await.get(node_id).map(|e| e.info.clone()))
    }

    /// Returns every node, including `Offline` and `Draining` ones.
    ///
    /// Status filtering belongs in `discover()`; the admin surface relies on
    /// seeing unhealthy nodes here.
    async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError> {
        Ok(self
            .nodes
            .read()
            .await
            .values()
            .map(|e| e.info.clone())
            .collect())
    }
}

#[async_trait]
impl NodeStatusWriter for ConnectedRegistry {
    async fn set_node_status(&self, node_id: &str, status: NodeStatus) -> Result<(), AppError> {
        self.set_status(node_id, status).await
    }
}

/// Write side of the embedded backend.
///
/// Exists so [`crate::cluster::ClusterServer`] can drive registration through one
/// interface for both backends. Every method delegates to the inherent method the
/// TCP handler used to call directly, so the embedded path behaves exactly as
/// before.
#[async_trait]
impl ServiceRegistrar for ConnectedRegistry {
    async fn register(&self, node: &NodeInfo) -> Result<RegistrationHandle, AppError> {
        ConnectedRegistry::register(
            self,
            node.id.clone(),
            node.role,
            node.endpoints.clone(),
            node.metadata.clone(),
        )
        .await;
        // No token: liveness here is the TCP connection itself, which the caller
        // already holds. Inventing an identifier would suggest this backend can
        // verify a refresh against it, which it cannot.
        Ok(RegistrationHandle::untokenized(&node.id))
    }

    /// Refreshes the display-only `last_seen_unix_ms`.
    ///
    /// Absence of the node is not an error: the connection that carried the
    /// registration is the real liveness signal, and it is still open.
    async fn keep_alive(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.touch(&handle.node_id).await;
        Ok(())
    }

    async fn deregister(&self, node_id: &str) -> Result<(), AppError> {
        self.unregister(node_id).await;
        Ok(())
    }

    /// Keeps the entry as `Offline` until the reaper evicts it, rather than
    /// removing it outright, which is the pre-existing disconnect behaviour.
    async fn on_connection_lost(&self, node_id: &str) -> Result<(), AppError> {
        self.mark_offline(node_id).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::{DiscoveryFilter, METADATA_SERVICE_NAME};

    const TTL_SECS: u64 = 60;

    fn service_metadata(name: &str) -> HashMap<String, String> {
        HashMap::from([(METADATA_SERVICE_NAME.to_string(), name.to_string())])
    }

    #[tokio::test]
    async fn test_register_and_get() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        let node = reg.get_node("n1").await.unwrap().unwrap();
        assert_eq!(node.id, "n1");
        assert_eq!(node.status, NodeStatus::Online);
        assert!(node.last_seen_unix_ms > 0);
    }

    #[tokio::test]
    async fn test_unregister() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.unregister("n1").await;
        assert!(reg.get_node("n1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_list_nodes() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.register("n2".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        let nodes = reg.list_nodes().await.unwrap();
        assert_eq!(nodes.len(), 2);
    }

    #[tokio::test]
    async fn test_set_status() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.set_status("n1", NodeStatus::Draining).await.unwrap();
        let node = reg.get_node("n1").await.unwrap().unwrap();
        assert_eq!(node.status, NodeStatus::Draining);
    }

    #[tokio::test]
    async fn test_set_status_missing_node_returns_node_not_found_code() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        let err = reg
            .set_status("ghost", NodeStatus::Draining)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterNodeNotFound);
        assert!(err.message.contains("ghost"));
    }

    #[tokio::test]
    async fn test_reap_offline_within_ttl_keeps_node() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("n1").await;

        let evicted = reg
            .reap_offline_at(Instant::now() + Duration::from_secs(TTL_SECS - 1))
            .await;
        assert_eq!(evicted, 0);
        assert!(reg.get_node("n1").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_reap_offline_beyond_ttl_evicts_node() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("n1").await;

        let evicted = reg
            .reap_offline_at(Instant::now() + Duration::from_secs(TTL_SECS + 1))
            .await;
        assert_eq!(evicted, 1);
        assert!(reg.get_node("n1").await.unwrap().is_none());
        assert!(reg.list_nodes().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_reap_offline_online_node_never_evicted() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;

        let evicted = reg
            .reap_offline_at(Instant::now() + Duration::from_secs(TTL_SECS * 100))
            .await;
        assert_eq!(evicted, 0);
        assert_eq!(
            reg.get_node("n1").await.unwrap().unwrap().status,
            NodeStatus::Online
        );
    }

    #[tokio::test]
    async fn test_reap_offline_draining_node_never_evicted() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.set_status("n1", NodeStatus::Draining).await.unwrap();

        let evicted = reg
            .reap_offline_at(Instant::now() + Duration::from_secs(TTL_SECS * 100))
            .await;
        assert_eq!(evicted, 0);
        assert_eq!(
            reg.get_node("n1").await.unwrap().unwrap().status,
            NodeStatus::Draining
        );
    }

    #[tokio::test]
    async fn test_mark_offline_with_zero_ttl_removes_immediately() {
        let reg = ConnectedRegistry::new(0);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("n1").await;
        assert!(reg.get_node("n1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_mark_offline_repeated_does_not_postpone_eviction() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("n1").await;
        // A second disconnect notification must not reset the TTL clock.
        reg.mark_offline("n1").await;

        let evicted = reg
            .reap_offline_at(Instant::now() + Duration::from_secs(TTL_SECS + 1))
            .await;
        assert_eq!(evicted, 1);
    }

    #[tokio::test]
    async fn test_register_existing_offline_node_revives_to_online() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("n1").await;
        assert_eq!(
            reg.get_node("n1").await.unwrap().unwrap().status,
            NodeStatus::Offline
        );

        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        let node = reg.get_node("n1").await.unwrap().unwrap();
        assert_eq!(node.status, NodeStatus::Online);
        assert_eq!(reg.list_nodes().await.unwrap().len(), 1, "no duplicate entry");

        // offline_since was cleared, so the node survives a later reap.
        let evicted = reg
            .reap_offline_at(Instant::now() + Duration::from_secs(TTL_SECS * 100))
            .await;
        assert_eq!(evicted, 0);
    }

    #[tokio::test]
    async fn test_list_nodes_returns_offline_and_draining_nodes() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("online".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.register("offline".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.register("draining".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("offline").await;
        reg.set_status("draining", NodeStatus::Draining)
            .await
            .unwrap();

        let nodes = reg.list_nodes().await.unwrap();
        assert_eq!(nodes.len(), 3, "observability must see unhealthy nodes");
    }

    #[tokio::test]
    async fn test_discover_excludes_offline_and_draining_nodes() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("online".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.register("offline".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.register("draining".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("offline").await;
        reg.set_status("draining", NodeStatus::Draining)
            .await
            .unwrap();

        let found = reg.discover(&DiscoveryFilter::default()).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "online");
    }

    #[tokio::test]
    async fn test_discover_filters_by_service_metadata() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register(
            "api-1".into(),
            NodeRole::Worker,
            vec![],
            service_metadata("api"),
        )
        .await;
        reg.register(
            "worker-1".into(),
            NodeRole::Worker,
            vec![],
            service_metadata("worker"),
        )
        .await;

        let found = reg.discover(&DiscoveryFilter::service("api")).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "api-1");
    }

    #[tokio::test]
    async fn test_touch_refreshes_last_seen() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        let before = reg.get_node("n1").await.unwrap().unwrap().last_seen_unix_ms;

        tokio::time::sleep(Duration::from_millis(5)).await;
        reg.touch("n1").await;

        let after = reg.get_node("n1").await.unwrap().unwrap().last_seen_unix_ms;
        assert!(after >= before);
    }

    #[tokio::test]
    async fn test_touch_missing_node_is_noop() {
        let reg = ConnectedRegistry::new(TTL_SECS);
        reg.touch("ghost").await;
        assert!(reg.list_nodes().await.unwrap().is_empty());
    }

    #[test]
    fn test_reaper_interval_is_clamped_to_bounds() {
        // 60s / 4 = 15s -> clamped down to the 10s ceiling.
        assert_eq!(reaper_interval(Duration::from_secs(60)), MAX_REAP_INTERVAL);
        // 2s / 4 = 500ms -> clamped up to the 1s floor.
        assert_eq!(reaper_interval(Duration::from_secs(2)), MIN_REAP_INTERVAL);
        // 20s / 4 = 5s -> used as-is.
        assert_eq!(
            reaper_interval(Duration::from_secs(20)),
            Duration::from_secs(5)
        );
    }

    #[tokio::test]
    async fn test_spawn_reaper_with_zero_ttl_does_not_panic() {
        let reg = Arc::new(ConnectedRegistry::new(0));
        reg.spawn_reaper(CancellationToken::new());
    }

    #[tokio::test]
    async fn test_spawn_reaper_evicts_expired_node() {
        // TTL of 2s yields a 1s scan interval after the lower-bound clamp.
        let reg = Arc::new(ConnectedRegistry::new(2));
        reg.register("n1".into(), NodeRole::Worker, vec![], HashMap::new())
            .await;
        reg.mark_offline("n1").await;

        let token = CancellationToken::new();
        reg.clone().spawn_reaper(token.clone());

        // Wait past TTL plus one scan interval.
        tokio::time::sleep(Duration::from_millis(3200)).await;
        assert!(reg.get_node("n1").await.unwrap().is_none());
        token.cancel();
    }
}