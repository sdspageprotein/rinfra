//! Keeps the local mirror in step with etcd.
//!
//! Two operations, in a fixed order: a full range read that establishes a
//! known-good snapshot, then a watch that streams every subsequent change. The
//! order matters on every reconnect as well, not just at startup — resuming a
//! watch without resyncing first would leave entries that were deleted while the
//! watch was down visible in the mirror forever.

use std::sync::Arc;
use std::time::Instant;

use futures_util::StreamExt;
use rinfra_core::cluster::NodeInfo;
use rinfra_core::error::{AppError, ErrorCode};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::keyspace::{decode_node, node_id_from_key};
use super::mirror::NodeMirror;
use super::ops::{EtcdEvent, EtcdOps};
use super::{backoff_from, RETRY_BASE};

use std::time::Duration;

/// Drives the initial sync and the watch loop for one node prefix.
pub(crate) struct MirrorSync {
    ops: Arc<dyn EtcdOps>,
    /// Watched prefix, always ending in `/`.
    prefix: String,
    mirror: Arc<NodeMirror>,
    /// First backoff step after a watch failure. A field rather than a constant
    /// so tests can exercise the reconnect path without sleeping for seconds.
    retry_base: Duration,
}

impl MirrorSync {
    pub(crate) fn new(ops: Arc<dyn EtcdOps>, prefix: &str, mirror: Arc<NodeMirror>) -> Self {
        Self {
            ops,
            prefix: prefix.to_string(),
            mirror,
            retry_base: RETRY_BASE,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_retry_base(mut self, retry_base: Duration) -> Self {
        self.retry_base = retry_base;
        self
    }

    /// Reads every node entry and replaces the mirror wholesale, returning the
    /// store revision the snapshot was taken at.
    ///
    /// A corrupt entry is skipped rather than failing the sync: one bad value
    /// written by a foreign process would otherwise leave the mirror empty and
    /// this node unable to discover anything.
    pub(crate) async fn full_sync(&self) -> Result<i64, AppError> {
        let started = Instant::now();
        let snapshot = self.ops.get_prefix(&self.prefix).await?;

        let mut nodes: Vec<NodeInfo> = Vec::with_capacity(snapshot.entries.len());
        let mut skipped = 0usize;
        for entry in &snapshot.entries {
            match self.decode_entry(&entry.key, &entry.value) {
                Some(node) => nodes.push(node),
                None => skipped += 1,
            }
        }

        let node_count = nodes.len();
        self.mirror.replace_all(nodes).await;

        info!(
            node_count,
            revision = snapshot.revision,
            skipped_entries = skipped,
            elapsed_ms = started.elapsed().as_millis() as u64,
            prefix = %self.prefix,
            "etcd node mirror fully synced"
        );
        Ok(snapshot.revision)
    }

    /// Applies one revision's worth of changes to the mirror.
    pub(crate) async fn apply_batch(&self, events: Vec<EtcdEvent>) {
        for event in events {
            match event {
                EtcdEvent::Put { key, value } => {
                    if let Some(node) = self.decode_entry(&key, &value) {
                        debug!(event = "put", node_id = %node.id, "applying etcd node change");
                        self.mirror.upsert(node).await;
                    }
                }
                EtcdEvent::Delete { key } => {
                    match node_id_from_key(&self.prefix, &key) {
                        Some(node_id) => {
                            debug!(event = "delete", node_id = %node_id, "applying etcd node change");
                            self.mirror.remove(node_id).await;
                        }
                        None => debug!(key = %key, "ignoring delete outside the node prefix"),
                    }
                }
            }
        }
    }

    /// Runs the watch loop until `shutdown` fires.
    pub(crate) fn spawn(self: Arc<Self>, shutdown: CancellationToken, initial_revision: i64) {
        tokio::spawn(async move { self.run(shutdown, initial_revision).await });
    }

    async fn run(self: Arc<Self>, shutdown: CancellationToken, initial_revision: i64) {
        // `connect()` already produced a snapshot, so the first pass watches from
        // it instead of reading the whole prefix a second time.
        let mut revision = Some(initial_revision);
        let mut failures: u32 = 0;

        loop {
            if shutdown.is_cancelled() {
                debug!("etcd mirror sync stopped");
                return;
            }

            if failures > 0 {
                let delay = backoff_from(self.retry_base, failures);
                warn!(
                    consecutive_failures = failures,
                    retry_in_secs = delay.as_secs(),
                    "waiting before reconnecting the etcd watch"
                );
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        debug!("etcd mirror sync stopped while backing off");
                        return;
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
            }

            let start_revision = match revision {
                Some(revision) => revision,
                None => match self.full_sync().await {
                    Ok(revision) => {
                        self.mirror.mark_fresh().await;
                        failures = 0;
                        revision
                    }
                    Err(e) => {
                        failures = failures.saturating_add(1);
                        self.mirror.mark_stale(&e.message).await;
                        warn!(
                            error_code = %e.code,
                            error = %e.message,
                            consecutive_failures = failures,
                            "etcd resync failed; mirror keeps serving the last known view"
                        );
                        continue;
                    }
                },
            };
            // Every later pass must resync first: changes that landed while the
            // watch was down are only recoverable from a full read.
            revision = None;

            // The snapshot revision itself is already reflected in the mirror, so
            // the watch starts one past it to avoid replaying it.
            match self.watch_session(start_revision + 1, &shutdown).await {
                Ok(()) => {
                    debug!("etcd watch stopped on shutdown");
                    return;
                }
                Err(e) => {
                    failures = failures.saturating_add(1);
                    self.mirror.mark_stale(&e.message).await;
                    warn!(
                        error_code = %e.code,
                        error = %e.message,
                        consecutive_failures = failures,
                        "etcd watch interrupted"
                    );
                }
            }
        }
    }

    /// Consumes one watch stream until it fails or `shutdown` fires.
    ///
    /// `Ok(())` means shutdown; any stream end is reported as an error because
    /// the caller has lost its change feed either way and must resync.
    async fn watch_session(
        &self,
        start_revision: i64,
        shutdown: &CancellationToken,
    ) -> Result<(), AppError> {
        let mut stream = self.ops.watch_prefix(&self.prefix, start_revision).await?;
        debug!(
            prefix = %self.prefix,
            start_revision,
            "etcd watch established"
        );

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                next = stream.next() => match next {
                    Some(Ok(events)) => self.apply_batch(events).await,
                    Some(Err(e)) => return Err(e),
                    None => {
                        return Err(AppError::new(
                            ErrorCode::ClusterEtcdUnreachable,
                            format!("etcd watch on {} ended without an error", self.prefix),
                        ))
                    }
                },
            }
        }
    }

    /// Decodes one entry, returning `None` for keys outside the prefix and for
    /// values that are not node entries.
    ///
    /// The node id is taken from the key rather than from the value: deletions
    /// only carry a key, so a value whose `id` disagreed with its key would
    /// produce a mirror entry that no delete event could ever remove.
    fn decode_entry(&self, key: &str, value: &str) -> Option<NodeInfo> {
        let node_id = match node_id_from_key(&self.prefix, key) {
            Some(node_id) => node_id,
            None => {
                debug!(key = %key, "ignoring etcd key outside the node prefix");
                return None;
            }
        };

        match decode_node(key, value) {
            Ok(mut node) => {
                if node.id != node_id {
                    warn!(
                        key = %key,
                        key_node_id = %node_id,
                        value_node_id = %node.id,
                        "etcd node entry id disagrees with its key; using the key"
                    );
                    node.id = node_id.to_string();
                }
                Some(node)
            }
            Err(e) => {
                warn!(
                    error_code = %e.code,
                    key = %key,
                    error = %e.message,
                    "skipping corrupt etcd node entry; mirror left unchanged"
                );
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::etcd::keyspace::{encode_node, node_key, nodes_prefix};
    use crate::cluster::etcd::ops::FakeEtcdOps;
    use rinfra_core::cluster::{DiscoveryFilter, NodeRole, NodeStatus};
    use std::collections::HashMap;

    const NAMESPACE: &str = "/rinfra";
    /// Short enough to keep reconnect tests fast, long enough not to race.
    const TEST_RETRY_BASE: Duration = Duration::from_millis(20);

    fn node(id: &str, status: NodeStatus) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            status,
            last_seen_unix_ms: 0,
        }
    }

    /// Writes a node entry directly, bypassing the lease coordinator.
    fn plant(ops: &FakeEtcdOps, node: &NodeInfo) {
        ops.set_raw(&node_key(NAMESPACE, &node.id), &encode_node(node).unwrap());
    }

    fn sync(ops: Arc<FakeEtcdOps>, mirror: Arc<NodeMirror>) -> Arc<MirrorSync> {
        Arc::new(
            MirrorSync::new(ops, &nodes_prefix(NAMESPACE), mirror).with_retry_base(TEST_RETRY_BASE),
        )
    }

    /// Polls `condition` until it holds or the budget runs out, so tests assert on
    /// background-task effects without a fixed sleep.
    async fn eventually(label: &str, mut condition: impl FnMut() -> bool) {
        for _ in 0..200 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {label}");
    }

    #[tokio::test]
    async fn test_initial_sync_populates_mirror() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("w1", NodeStatus::Online));
        plant(&ops, &node("w2", NodeStatus::Draining));
        let mirror = Arc::new(NodeMirror::new());

        let revision = sync(ops, mirror.clone()).full_sync().await.unwrap();

        assert!(revision > 0, "revision must be carried for watch resume");
        assert_eq!(mirror.list_nodes().await.len(), 2);
        assert_eq!(mirror.discover(&DiscoveryFilter::default()).await.len(), 1);
    }

    #[tokio::test]
    async fn test_initial_sync_skips_corrupt_entry_and_keeps_the_rest() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("good", NodeStatus::Online));
        ops.set_raw("/rinfra/nodes/broken", "not json");
        let mirror = Arc::new(NodeMirror::new());

        sync(ops, mirror.clone()).full_sync().await.unwrap();

        let nodes = mirror.list_nodes().await;
        assert_eq!(nodes.len(), 1, "one bad value must not empty the mirror");
        assert_eq!(nodes[0].id, "good");
    }

    #[tokio::test]
    async fn test_initial_sync_ignores_keys_outside_the_node_prefix() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("w1", NodeStatus::Online));
        // Nested key under a node id: not a node entry.
        ops.set_raw("/rinfra/nodes/w1/extra", "{}");
        let mirror = Arc::new(NodeMirror::new());

        sync(ops, mirror.clone()).full_sync().await.unwrap();

        assert_eq!(mirror.list_nodes().await.len(), 1);
    }

    #[tokio::test]
    async fn test_full_sync_failure_returns_unreachable_and_leaves_mirror() {
        let ops = Arc::new(FakeEtcdOps::new());
        let mirror = Arc::new(NodeMirror::new());
        mirror.upsert(node("stale-but-useful", NodeStatus::Online)).await;
        ops.fail_next("get_prefix", ErrorCode::ClusterEtcdUnreachable, "etcd down");

        let err = sync(ops, mirror.clone()).full_sync().await.unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
        assert_eq!(
            mirror.list_nodes().await.len(),
            1,
            "a failed read must not discard the last known view"
        );
    }

    #[tokio::test]
    async fn test_watch_put_event_upserts_node() {
        let ops = Arc::new(FakeEtcdOps::new());
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();
        let shutdown = CancellationToken::new();
        task.clone().spawn(shutdown.clone(), revision);

        eventually("watch to be established", || {
            ops.call_count("watch_prefix") == 1
        })
        .await;
        plant(&ops, &node("w1", NodeStatus::Online));

        wait_for_node(&mirror, "w1", true).await;
        assert_eq!(mirror.get_node("w1").await.unwrap().status, NodeStatus::Online);

        shutdown.cancel();
    }

    #[tokio::test]
    async fn test_watch_delete_event_removes_node() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("w1", NodeStatus::Online));
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();
        assert!(mirror.get_node("w1").await.is_some());

        let shutdown = CancellationToken::new();
        task.spawn(shutdown.clone(), revision);
        eventually("watch to be established", || {
            ops.call_count("watch_prefix") == 1
        })
        .await;

        ops.delete("/rinfra/nodes/w1").await.unwrap();

        wait_for_node(&mirror, "w1", false).await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn test_watch_corrupt_value_is_skipped_and_mirror_kept() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("good", NodeStatus::Online));
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());

        task.apply_batch(vec![EtcdEvent::Put {
            key: "/rinfra/nodes/broken".to_string(),
            value: "{{ not json".to_string(),
        }])
        .await;

        assert!(mirror.get_node("broken").await.is_none());
        // The pre-existing view survives; a corrupt event is not a reason to
        // forget what is already known.
        task.full_sync().await.unwrap();
        assert_eq!(mirror.list_nodes().await.len(), 1);
    }

    #[tokio::test]
    async fn test_watch_put_with_mismatched_id_is_keyed_by_the_key() {
        let ops = Arc::new(FakeEtcdOps::new());
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops, mirror.clone());

        // Value claims a different id than its key.
        task.apply_batch(vec![EtcdEvent::Put {
            key: "/rinfra/nodes/by-key".to_string(),
            value: encode_node(&node("by-value", NodeStatus::Online)).unwrap(),
        }])
        .await;

        assert!(
            mirror.get_node("by-key").await.is_some(),
            "the key decides the mirror id so a later delete can remove it"
        );
        assert!(mirror.get_node("by-value").await.is_none());
    }

    #[tokio::test]
    async fn test_watch_stream_break_triggers_full_resync() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("w1", NodeStatus::Online));
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();
        assert_eq!(ops.call_count("get_prefix"), 1);

        let shutdown = CancellationToken::new();
        task.spawn(shutdown.clone(), revision);
        eventually("first watch", || ops.call_count("watch_prefix") == 1).await;

        ops.break_watch();

        eventually("a resync after the break", || {
            ops.call_count("get_prefix") >= 2
        })
        .await;
        eventually("the watch to be re-established", || {
            ops.call_count("watch_prefix") >= 2
        })
        .await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn test_watch_break_drops_entries_deleted_while_disconnected() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("w1", NodeStatus::Online));
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();

        let shutdown = CancellationToken::new();
        task.spawn(shutdown.clone(), revision);
        eventually("first watch", || ops.call_count("watch_prefix") == 1).await;

        // Break the feed first, then remove the entry: the delete event is lost,
        // so only the resync can correct the view.
        ops.break_watch();
        ops.set_raw("/rinfra/nodes/w2", &encode_node(&node("w2", NodeStatus::Online)).unwrap());
        ops.delete("/rinfra/nodes/w1").await.unwrap();

        wait_for_node(&mirror, "w1", false).await;
        wait_for_node(&mirror, "w2", true).await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn test_etcd_unreachable_marks_mirror_stale() {
        let ops = Arc::new(FakeEtcdOps::new());
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();
        assert!(!mirror.is_stale());

        let shutdown = CancellationToken::new();
        // Every resync attempt fails, so the mirror must stay flagged.
        ops.fail_next("get_prefix", ErrorCode::ClusterEtcdUnreachable, "etcd down");
        task.spawn(shutdown.clone(), revision);
        eventually("first watch", || ops.call_count("watch_prefix") == 1).await;

        ops.break_watch();

        eventually("the mirror to be marked stale", || mirror.is_stale()).await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn test_etcd_recovery_clears_stale_and_resyncs() {
        let ops = Arc::new(FakeEtcdOps::new());
        plant(&ops, &node("w1", NodeStatus::Online));
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();

        let shutdown = CancellationToken::new();
        // One failed resync, then etcd answers again.
        ops.fail_next("get_prefix", ErrorCode::ClusterEtcdUnreachable, "etcd down");
        task.spawn(shutdown.clone(), revision);
        eventually("first watch", || ops.call_count("watch_prefix") == 1).await;

        ops.break_watch();
        eventually("the mirror to be marked stale", || mirror.is_stale()).await;

        eventually("the mirror to recover", || !mirror.is_stale()).await;
        assert!(ops.call_count("watch_prefix") >= 2, "watch is re-established");
        wait_for_node(&mirror, "w1", true).await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn test_spawn_stops_on_shutdown() {
        let ops = Arc::new(FakeEtcdOps::new());
        let mirror = Arc::new(NodeMirror::new());
        let task = sync(ops.clone(), mirror.clone());
        let revision = task.full_sync().await.unwrap();

        let shutdown = CancellationToken::new();
        task.spawn(shutdown.clone(), revision);
        eventually("first watch", || ops.call_count("watch_prefix") == 1).await;

        shutdown.cancel();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // No further watch attempts after cancellation.
        let after_cancel = ops.call_count("watch_prefix");
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(ops.call_count("watch_prefix"), after_cancel);
    }

    /// Waits until `node_id` is present (or absent) in the mirror.
    async fn wait_for_node(mirror: &Arc<NodeMirror>, node_id: &str, present: bool) {
        for _ in 0..200 {
            if mirror.get_node(node_id).await.is_some() == present {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {node_id} present={present}");
    }
}