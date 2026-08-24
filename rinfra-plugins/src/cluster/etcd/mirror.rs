//! In-process mirror of the etcd node set.
//!
//! Discovery reads hit this cache, never etcd. Two consequences follow, and both
//! are intentional: a `discover()` call costs no network round trip, and a
//! temporary loss of etcd does not take discovery down with it. The price is that
//! the view can lag, which is why the mirror tracks and exposes its own
//! staleness — a degraded cache that looks healthy is worse than one that fails.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use rinfra_core::cluster::{now_unix_ms, DiscoveryFilter, NodeInfo, NodeStatus, NodeWatch};
use tokio::sync::RwLock;
use tracing::{info, warn};

pub(crate) struct NodeMirror {
    nodes: RwLock<HashMap<String, NodeInfo>>,
    stale: AtomicBool,
    last_sync_unix_ms: AtomicU64,
    /// Monotonic instant at which the mirror went stale, so recovery can report
    /// how long the degradation lasted. `Instant` rather than a wall clock so an
    /// NTP correction cannot produce a negative or absurd duration.
    stale_since: Mutex<Option<Instant>>,
    changes: tokio::sync::watch::Sender<Arc<Vec<NodeInfo>>>,
}

impl NodeMirror {
    pub(crate) fn new() -> Self {
        let (changes, _) = tokio::sync::watch::channel(Arc::new(Vec::new()));
        Self {
            nodes: RwLock::new(HashMap::new()),
            stale: AtomicBool::new(false),
            last_sync_unix_ms: AtomicU64::new(0),
            stale_since: Mutex::new(None),
            changes,
        }
    }

    /// Replaces the whole view, used by the initial sync and by every resync
    /// after a watch reconnect.
    ///
    /// A wholesale replace, rather than a merge, is what makes a resync
    /// self-correcting: entries deleted while the watch was down disappear
    /// instead of lingering forever.
    pub(crate) async fn replace_all(&self, nodes: Vec<NodeInfo>) {
        {
            let mut guard = self.nodes.write().await;
            guard.clear();
            for node in nodes {
                guard.insert(node.id.clone(), node);
            }
        }
        self.last_sync_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        self.broadcast().await;
    }

    pub(crate) async fn upsert(&self, node: NodeInfo) {
        self.nodes.write().await.insert(node.id.clone(), node);
        self.last_sync_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        self.broadcast().await;
    }

    pub(crate) async fn remove(&self, node_id: &str) {
        let removed = self.nodes.write().await.remove(node_id).is_some();
        self.last_sync_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        if removed {
            self.broadcast().await;
        }
    }

    pub(crate) async fn get_node(&self, node_id: &str) -> Option<NodeInfo> {
        self.nodes.read().await.get(node_id).cloned()
    }

    /// Every node, including `Offline` and `Draining` ones, for observability.
    pub(crate) async fn list_nodes(&self) -> Vec<NodeInfo> {
        self.snapshot().await
    }

    /// `Online` nodes matching `filter`.
    ///
    /// Filtering delegates to [`DiscoveryFilter::matches`] and the shared
    /// `Online` rule so the etcd backend cannot drift from the embedded one.
    pub(crate) async fn discover(&self, filter: &DiscoveryFilter) -> Vec<NodeInfo> {
        self.nodes
            .read()
            .await
            .values()
            .filter(|n| n.status == NodeStatus::Online && filter.matches(n))
            .cloned()
            .collect()
    }

    pub(crate) fn subscribe(&self) -> NodeWatch {
        self.changes.subscribe()
    }

    pub(crate) fn is_stale(&self) -> bool {
        self.stale.load(Ordering::Relaxed)
    }

    pub(crate) fn last_sync_unix_ms(&self) -> u64 {
        self.last_sync_unix_ms.load(Ordering::Relaxed)
    }

    /// Flags the view as possibly outdated.
    ///
    /// Logged at `warn` only on the transition, not on every failed attempt: a
    /// long etcd outage retries continuously and would otherwise bury the rest of
    /// the log.
    pub(crate) async fn mark_stale(&self, reason: &str) {
        if self.stale.swap(true, Ordering::Relaxed) {
            return;
        }
        *self.stale_since.lock().unwrap() = Some(Instant::now());
        // Read the count before logging: an `.await` inside the macro arguments
        // would make the enclosing future non-`Send` and unusable in a spawned
        // task.
        let node_count = self.nodes.read().await.len();
        warn!(
            reason = %reason,
            last_sync_unix_ms = self.last_sync_unix_ms(),
            node_count,
            "cluster node mirror is stale; discovery keeps serving the last known view"
        );
    }

    /// Clears the stale flag, reporting how long the degradation lasted.
    pub(crate) async fn mark_fresh(&self) {
        if !self.stale.swap(false, Ordering::Relaxed) {
            return;
        }
        let degraded_for = self
            .stale_since
            .lock()
            .unwrap()
            .take()
            .map(|since| since.elapsed().as_secs())
            .unwrap_or(0);
        let node_count = self.nodes.read().await.len();
        info!(
            degraded_duration_secs = degraded_for,
            node_count, "cluster node mirror is fresh again"
        );
    }

    /// Node set sorted by id, so watch subscribers and API responses see a
    /// stable order instead of `HashMap` iteration order.
    async fn snapshot(&self) -> Vec<NodeInfo> {
        let mut nodes: Vec<NodeInfo> = self.nodes.read().await.values().cloned().collect();
        nodes.sort_by(|a, b| a.id.cmp(&b.id));
        nodes
    }

    async fn broadcast(&self) {
        // A send error means nobody is subscribed, which is normal for a node
        // that only registers and never watches.
        let _ = self.changes.send(Arc::new(self.snapshot().await));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::{Endpoint, NodeRole, METADATA_SERVICE_NAME};

    fn node(id: &str, status: NodeStatus) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![Endpoint {
                protocol: "http".into(),
                address: format!("10.0.0.1:{}", 8080),
            }],
            metadata: HashMap::new(),
            status,
            last_seen_unix_ms: 0,
        }
    }

    fn service_node(id: &str, service: &str) -> NodeInfo {
        let mut node = node(id, NodeStatus::Online);
        node.metadata
            .insert(METADATA_SERVICE_NAME.to_string(), service.to_string());
        node
    }

    #[tokio::test]
    async fn test_mirror_replace_all_overwrites_previous_snapshot() {
        let mirror = NodeMirror::new();
        mirror
            .replace_all(vec![node("a", NodeStatus::Online), node("b", NodeStatus::Online)])
            .await;
        assert_eq!(mirror.list_nodes().await.len(), 2);

        mirror.replace_all(vec![node("c", NodeStatus::Online)]).await;
        let nodes = mirror.list_nodes().await;
        assert_eq!(nodes.len(), 1, "stale entries must not survive a resync");
        assert_eq!(nodes[0].id, "c");
    }

    #[tokio::test]
    async fn test_mirror_upsert_then_remove_updates_view() {
        let mirror = NodeMirror::new();
        mirror.upsert(node("a", NodeStatus::Online)).await;
        assert!(mirror.get_node("a").await.is_some());

        // Upsert of the same id replaces rather than duplicates.
        mirror.upsert(node("a", NodeStatus::Draining)).await;
        assert_eq!(mirror.list_nodes().await.len(), 1);
        assert_eq!(
            mirror.get_node("a").await.unwrap().status,
            NodeStatus::Draining
        );

        mirror.remove("a").await;
        assert!(mirror.get_node("a").await.is_none());
        assert!(mirror.list_nodes().await.is_empty());
    }

    #[tokio::test]
    async fn test_mirror_discover_excludes_non_online_nodes() {
        let mirror = NodeMirror::new();
        mirror
            .replace_all(vec![
                node("online", NodeStatus::Online),
                node("draining", NodeStatus::Draining),
                node("offline", NodeStatus::Offline),
            ])
            .await;

        let found = mirror.discover(&DiscoveryFilter::default()).await;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "online");
    }

    #[tokio::test]
    async fn test_mirror_discover_applies_service_filter() {
        let mirror = NodeMirror::new();
        mirror
            .replace_all(vec![service_node("api-1", "api"), service_node("job-1", "job")])
            .await;

        let found = mirror.discover(&DiscoveryFilter::service("api")).await;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "api-1");
    }

    #[tokio::test]
    async fn test_mirror_list_nodes_includes_draining_and_offline() {
        let mirror = NodeMirror::new();
        mirror
            .replace_all(vec![
                node("online", NodeStatus::Online),
                node("draining", NodeStatus::Draining),
                node("offline", NodeStatus::Offline),
            ])
            .await;

        let nodes = mirror.list_nodes().await;
        assert_eq!(nodes.len(), 3, "observability must see unhealthy nodes");
        // Sorted by id for a stable view.
        assert_eq!(
            nodes.iter().map(|n| n.id.as_str()).collect::<Vec<_>>(),
            vec!["draining", "offline", "online"]
        );
    }

    #[tokio::test]
    async fn test_mirror_change_notifies_watch_subscriber() {
        let mirror = NodeMirror::new();
        let mut watch = mirror.subscribe();
        assert!(watch.borrow_and_update().is_empty());

        mirror.upsert(node("a", NodeStatus::Online)).await;

        watch.changed().await.unwrap();
        let pushed = watch.borrow_and_update().clone();
        assert_eq!(pushed.len(), 1);
        assert_eq!(pushed[0].id, "a");
    }

    #[tokio::test]
    async fn test_mirror_remove_missing_node_does_not_notify() {
        let mirror = NodeMirror::new();
        let mut watch = mirror.subscribe();
        watch.borrow_and_update();

        mirror.remove("ghost").await;

        // No change was made, so no push should have happened.
        assert!(!watch.has_changed().unwrap());
    }

    #[tokio::test]
    async fn test_mirror_mark_stale_then_fresh_toggles_flag() {
        let mirror = NodeMirror::new();
        assert!(!mirror.is_stale());

        mirror.mark_stale("etcd unreachable").await;
        assert!(mirror.is_stale());
        // Repeated marking is idempotent.
        mirror.mark_stale("etcd unreachable").await;
        assert!(mirror.is_stale());

        mirror.mark_fresh().await;
        assert!(!mirror.is_stale());
    }

    #[tokio::test]
    async fn test_mirror_replace_all_updates_last_sync_timestamp() {
        let mirror = NodeMirror::new();
        assert_eq!(mirror.last_sync_unix_ms(), 0);

        mirror.replace_all(vec![node("a", NodeStatus::Online)]).await;
        assert!(mirror.last_sync_unix_ms() > 0);
    }
}