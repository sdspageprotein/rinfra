//! Lease ownership and keep-alive for etcd-registered nodes.
//!
//! One lease per registered node, and this process keeps alive exactly the leases
//! it granted. A worker owns a single lease (its own); a main node acting as
//! protocol gateway owns one per connected SDK client as well.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rinfra_core::cluster::{now_unix_ms, NodeInfo, NodeStatus, RegistrationHandle};
use rinfra_core::error::{AppError, ErrorCode};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::keyspace::{decode_node, encode_node, node_key};
use super::ops::EtcdOps;
use super::retry_delay;

/// Floor for the keep-alive interval, so a misconfigured 1-second TTL cannot turn
/// into a busy loop against etcd.
const MIN_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(1);

/// Divisor applied to the lease TTL to obtain the keep-alive interval.
///
/// Three means two consecutive round trips can be lost before the lease expires,
/// which is what makes an ordinary network hiccup survivable.
const KEEP_ALIVE_DIVISOR: u64 = 3;

/// A registration whose lease this process granted and must refresh.
struct OwnedLease {
    lease_id: i64,
    info: NodeInfo,
    /// Monotonic instant of the last successful keep-alive, used to report how
    /// long a lease went unrefreshed before etcd reclaimed it.
    last_keep_alive: Instant,
}

pub(crate) struct LeaseCoordinator {
    ops: Arc<dyn EtcdOps>,
    namespace: String,
    lease_ttl_secs: i64,
    owned: RwLock<HashMap<String, OwnedLease>>,
}

impl LeaseCoordinator {
    pub(crate) fn new(ops: Arc<dyn EtcdOps>, namespace: &str, lease_ttl_secs: i64) -> Self {
        Self {
            ops,
            namespace: namespace.to_string(),
            lease_ttl_secs,
            owned: RwLock::new(HashMap::new()),
        }
    }

    /// Keep-alive interval: a third of the TTL, never below one second.
    pub(crate) fn keep_alive_interval(lease_ttl_secs: i64) -> Duration {
        let ttl = lease_ttl_secs.max(0) as u64;
        Duration::from_secs(ttl / KEEP_ALIVE_DIVISOR).max(MIN_KEEP_ALIVE_INTERVAL)
    }

    /// Grants a lease and writes the node entry under it.
    ///
    /// Re-registering an id replaces the previous entry and revokes the previous
    /// lease, so a re-register cannot leave a second copy of the node alive until
    /// the old lease happens to expire.
    pub(crate) async fn register(
        &self,
        node: &NodeInfo,
    ) -> Result<RegistrationHandle, AppError> {
        let previous = self.owned.write().await.remove(&node.id);

        let lease_id = self.ops.grant_lease(self.lease_ttl_secs).await?;
        let mut info = node.clone();
        info.last_seen_unix_ms = now_unix_ms();

        let key = node_key(&self.namespace, &node.id);
        if let Err(e) = self
            .ops
            .put_with_lease(&key, &encode_node(&info)?, lease_id)
            .await
        {
            // The lease is useless without its entry; leaving it behind would
            // hold a slot in etcd until the TTL elapsed.
            let _ = self.ops.revoke(lease_id).await;
            return Err(e);
        }

        if let Some(previous) = previous
            && previous.lease_id != lease_id
        {
            let _ = self.ops.revoke(previous.lease_id).await;
        }

        self.owned.write().await.insert(
            node.id.clone(),
            OwnedLease {
                lease_id,
                info,
                last_keep_alive: Instant::now(),
            },
        );

        info!(
            node_id = %node.id,
            lease_id,
            lease_ttl_secs = self.lease_ttl_secs,
            key = %key,
            "node registered in etcd"
        );
        Ok(RegistrationHandle {
            node_id: node.id.clone(),
            liveness_token: lease_id,
        })
    }

    /// Refreshes one registration's lease, re-registering if etcd already
    /// reclaimed it.
    ///
    /// The current lease is looked up by `node_id` rather than taken from
    /// `handle.liveness_token`: a re-registration replaces the lease id, and a
    /// caller holding the old handle would otherwise keep refreshing a lease that
    /// no longer backs its entry.
    pub(crate) async fn keep_alive(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        let node_id = handle.node_id.as_str();
        let (lease_id, last_keep_alive) = {
            let owned = self.owned.read().await;
            match owned.get(node_id) {
                Some(entry) => (entry.lease_id, entry.last_keep_alive),
                None => {
                    return Err(AppError::new(
                        ErrorCode::ClusterNodeNotFound,
                        format!("node {node_id} holds no etcd lease in this process"),
                    ))
                }
            }
        };

        match self.ops.keep_alive(lease_id).await {
            Ok(()) => {
                // `last_seen_unix_ms` is refreshed on the locally tracked copy
                // only. Writing it back to etcd on every interval would produce
                // one write and one watch event per node per interval, which is
                // exactly the O(N^2) traffic this backend exists to remove. In
                // etcd mode liveness is the key's existence, bounded by the
                // lease TTL; this timestamp records the last registration or
                // status write.
                let mut owned = self.owned.write().await;
                if let Some(entry) = owned.get_mut(node_id) {
                    entry.last_keep_alive = Instant::now();
                    entry.info.last_seen_unix_ms = now_unix_ms();
                }
                debug!(node_id = %node_id, lease_id, "etcd lease refreshed");
                Ok(())
            }
            Err(e) if e.code == ErrorCode::ClusterEtcdLeaseExpired => {
                warn!(
                    node_id = %node_id,
                    lease_id,
                    unrefreshed_secs = last_keep_alive.elapsed().as_secs(),
                    error_code = %e.code,
                    "etcd lease expired; re-registering node"
                );
                let info = {
                    let owned = self.owned.read().await;
                    owned.get(node_id).map(|entry| entry.info.clone())
                };
                match info {
                    Some(info) => {
                        let handle = self.register(&info).await?;
                        info!(
                            node_id = %node_id,
                            previous_lease_id = lease_id,
                            lease_id = handle.liveness_token,
                            "node re-registered in etcd after lease expiry"
                        );
                        Ok(())
                    }
                    None => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Refreshes every owned registration, returning the first failure.
    ///
    /// Returns the number of registrations refreshed so the caller can tell "all
    /// good" from "nothing to do".
    pub(crate) async fn keep_alive_all(&self) -> Result<usize, AppError> {
        let node_ids: Vec<String> = self.owned.read().await.keys().cloned().collect();
        let mut refreshed = 0usize;
        for node_id in node_ids {
            let handle = RegistrationHandle {
                node_id: node_id.clone(),
                liveness_token: 0,
            };
            match self.keep_alive(&handle).await {
                Ok(()) => refreshed += 1,
                // Absent means the node deregistered between the snapshot and
                // the refresh, which is a normal race rather than a failure.
                Err(e) if e.code == ErrorCode::ClusterNodeNotFound => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(refreshed)
    }

    /// Overwrites a node's status, preserving the lease that owns its entry.
    ///
    /// The current value is read from etcd rather than from local state so a node
    /// whose lease this process does not own (any node, via the admin API) can
    /// still be updated, and so the write cannot clobber fields another node
    /// changed.
    pub(crate) async fn set_status(
        &self,
        node_id: &str,
        status: NodeStatus,
    ) -> Result<(), AppError> {
        let key = node_key(&self.namespace, node_id);
        let entry = self.ops.get(&key).await?.ok_or_else(|| {
            AppError::new(
                ErrorCode::ClusterNodeNotFound,
                format!("node {node_id} is not present in etcd at {key}"),
            )
        })?;

        let mut info = decode_node(&entry.key, &entry.value)?;
        let from = info.status;
        info.status = status;
        info.last_seen_unix_ms = now_unix_ms();

        // Reusing the existing lease id is what keeps the entry ephemeral. A put
        // without it would detach the lease and leave a permanent key behind.
        self.ops
            .put_with_lease(&key, &encode_node(&info)?, entry.lease_id)
            .await?;

        if let Some(owned) = self.owned.write().await.get_mut(node_id) {
            owned.info = info;
        }

        info!(
            node_id = %node_id,
            from = from.as_str(),
            to = status.as_str(),
            lease_id = entry.lease_id,
            "node status updated in etcd"
        );
        Ok(())
    }

    /// Removes a node's entry.
    ///
    /// Revoking the lease is preferred over deleting the key: it removes the entry
    /// and releases the lease in one round trip, and it cannot leave a lease alive
    /// with nothing attached.
    pub(crate) async fn deregister(&self, node_id: &str) -> Result<(), AppError> {
        let owned = self.owned.write().await.remove(node_id);
        match owned {
            Some(entry) => {
                self.ops.revoke(entry.lease_id).await?;
                info!(node_id = %node_id, lease_id = entry.lease_id, "node lease revoked");
            }
            None => {
                // Not our lease: delete the key directly so an operator can still
                // evict a stale entry from any node.
                let key = node_key(&self.namespace, node_id);
                self.ops.delete(&key).await?;
                info!(node_id = %node_id, key = %key, "node entry deleted from etcd");
            }
        }
        Ok(())
    }

    /// Node ids whose leases this process owns.
    pub(crate) async fn owned_node_ids(&self) -> Vec<String> {
        self.owned.read().await.keys().cloned().collect()
    }

    /// Locally tracked copy of a registered node.
    #[cfg(test)]
    pub(crate) async fn owned_node(&self, node_id: &str) -> Option<NodeInfo> {
        self.owned
            .read()
            .await
            .get(node_id)
            .map(|entry| entry.info.clone())
    }

    #[cfg(test)]
    pub(crate) async fn lease_id_of(&self, node_id: &str) -> Option<i64> {
        self.owned.read().await.get(node_id).map(|e| e.lease_id)
    }

    /// Runs the keep-alive loop until `shutdown` fires.
    ///
    /// A failure switches from the fixed interval to exponential backoff: hammering
    /// an unreachable etcd every TTL/3 adds load without improving recovery time.
    pub(crate) fn spawn_keep_alive(self: Arc<Self>, shutdown: CancellationToken) {
        let interval = Self::keep_alive_interval(self.lease_ttl_secs);
        info!(
            interval_secs = interval.as_secs(),
            lease_ttl_secs = self.lease_ttl_secs,
            "starting etcd lease keep-alive"
        );

        tokio::spawn(async move {
            let mut consecutive_failures: u32 = 0;
            loop {
                let delay = if consecutive_failures == 0 {
                    interval
                } else {
                    retry_delay(consecutive_failures)
                };

                tokio::select! {
                    _ = shutdown.cancelled() => {
                        debug!("etcd lease keep-alive stopped");
                        return;
                    }
                    _ = tokio::time::sleep(delay) => {}
                }

                match self.keep_alive_all().await {
                    Ok(_) => consecutive_failures = 0,
                    Err(e) => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        warn!(
                            error_code = %e.code,
                            error = %e.message,
                            consecutive_failures,
                            next_retry_secs = retry_delay(consecutive_failures).as_secs(),
                            "etcd lease keep-alive failed"
                        );
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::etcd::ops::FakeEtcdOps;
    use rinfra_core::cluster::{NodeRole, NodeStatus};

    const NAMESPACE: &str = "/rinfra";
    const TTL: i64 = 15;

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

    fn coordinator(ops: Arc<FakeEtcdOps>) -> LeaseCoordinator {
        LeaseCoordinator::new(ops, NAMESPACE, TTL)
    }

    #[test]
    fn test_keep_alive_interval_is_one_third_of_ttl() {
        assert_eq!(
            LeaseCoordinator::keep_alive_interval(15),
            Duration::from_secs(5)
        );
        assert_eq!(
            LeaseCoordinator::keep_alive_interval(30),
            Duration::from_secs(10)
        );
        // Below the floor the interval clamps to one second rather than zero.
        assert_eq!(
            LeaseCoordinator::keep_alive_interval(2),
            MIN_KEEP_ALIVE_INTERVAL
        );
        assert_eq!(
            LeaseCoordinator::keep_alive_interval(0),
            MIN_KEEP_ALIVE_INTERVAL
        );
    }

    #[tokio::test]
    async fn test_register_writes_node_entry_under_new_lease() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());

        let handle = coordinator.register(&node("w1")).await.unwrap();

        assert_eq!(handle.node_id, "w1");
        assert!(handle.liveness_token > 0, "etcd lease id must be recorded");
        assert!(ops.contains_key("/rinfra/nodes/w1"));
        assert_eq!(ops.lease_of("/rinfra/nodes/w1"), Some(handle.liveness_token));
        assert!(ops.lease_is_live(handle.liveness_token));
    }

    #[tokio::test]
    async fn test_register_failure_revokes_the_orphaned_lease() {
        let ops = Arc::new(FakeEtcdOps::new());
        ops.fail_next(
            "put_with_lease",
            ErrorCode::ClusterEtcdUnreachable,
            "etcd down",
        );
        let coordinator = coordinator(ops.clone());

        let err = coordinator.register(&node("w1")).await.unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
        assert_eq!(ops.call_count("revoke"), 1, "lease must not be leaked");
        assert!(!ops.contains_key("/rinfra/nodes/w1"));
    }

    #[tokio::test]
    async fn test_register_twice_revokes_the_previous_lease() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());

        let first = coordinator.register(&node("w1")).await.unwrap();
        let second = coordinator.register(&node("w1")).await.unwrap();

        assert_ne!(first.liveness_token, second.liveness_token);
        assert!(!ops.lease_is_live(first.liveness_token));
        assert!(ops.lease_is_live(second.liveness_token));
        assert_eq!(ops.lease_of("/rinfra/nodes/w1"), Some(second.liveness_token));
    }

    #[tokio::test]
    async fn test_keep_alive_refreshes_last_seen() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());
        let handle = coordinator.register(&node("w1")).await.unwrap();
        let before = coordinator.owned_node("w1").await.unwrap().last_seen_unix_ms;

        tokio::time::sleep(Duration::from_millis(5)).await;
        coordinator.keep_alive(&handle).await.unwrap();

        let after = coordinator.owned_node("w1").await.unwrap().last_seen_unix_ms;
        assert!(after >= before);
        assert_eq!(ops.call_count("keep_alive"), 1);
    }

    #[tokio::test]
    async fn test_keep_alive_failure_does_not_refresh_last_seen() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());
        let handle = coordinator.register(&node("w1")).await.unwrap();
        let before = coordinator.owned_node("w1").await.unwrap().last_seen_unix_ms;

        ops.fail_next("keep_alive", ErrorCode::ClusterEtcdUnreachable, "etcd down");
        tokio::time::sleep(Duration::from_millis(5)).await;

        let err = coordinator.keep_alive(&handle).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);

        let after = coordinator.owned_node("w1").await.unwrap().last_seen_unix_ms;
        assert_eq!(after, before, "a failed refresh must not look successful");
    }

    #[tokio::test]
    async fn test_keep_alive_lease_expired_triggers_reregister() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());
        let handle = coordinator.register(&node("w1")).await.unwrap();

        // etcd reclaims the lease, which also removes the entry.
        ops.expire_lease(handle.liveness_token);
        assert!(!ops.contains_key("/rinfra/nodes/w1"));

        coordinator.keep_alive(&handle).await.unwrap();

        let new_lease = coordinator.lease_id_of("w1").await.unwrap();
        assert_ne!(new_lease, handle.liveness_token, "a fresh lease is granted");
        assert!(ops.contains_key("/rinfra/nodes/w1"), "entry is rewritten");
        assert_eq!(ops.lease_of("/rinfra/nodes/w1"), Some(new_lease));
    }

    #[tokio::test]
    async fn test_keep_alive_unknown_node_returns_node_not_found() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops);

        let err = coordinator
            .keep_alive(&RegistrationHandle::untokenized("ghost"))
            .await
            .unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterNodeNotFound);
    }

    #[tokio::test]
    async fn test_keep_alive_all_refreshes_every_owned_registration() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());
        coordinator.register(&node("w1")).await.unwrap();
        coordinator.register(&node("w2")).await.unwrap();

        let refreshed = coordinator.keep_alive_all().await.unwrap();

        assert_eq!(refreshed, 2);
        assert_eq!(ops.call_count("keep_alive"), 2);
    }

    #[tokio::test]
    async fn test_set_status_reuses_existing_lease() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());
        let handle = coordinator.register(&node("w1")).await.unwrap();

        coordinator
            .set_status("w1", NodeStatus::Draining)
            .await
            .unwrap();

        assert_eq!(
            ops.lease_of("/rinfra/nodes/w1"),
            Some(handle.liveness_token),
            "the entry must stay ephemeral under its original lease"
        );
        let stored = ops.value_of("/rinfra/nodes/w1").unwrap();
        assert!(stored.contains("Draining"));
    }

    #[tokio::test]
    async fn test_set_status_missing_node_returns_node_not_found() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops);

        let err = coordinator
            .set_status("ghost", NodeStatus::Draining)
            .await
            .unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterNodeNotFound);
        assert!(err.message.contains("ghost"));
    }

    #[tokio::test]
    async fn test_set_status_on_foreign_node_preserves_its_lease() {
        // A node whose lease this process does not own, as if written by a peer.
        let ops = Arc::new(FakeEtcdOps::new());
        let foreign_lease = ops.grant_lease(TTL).await.unwrap();
        ops.put_with_lease(
            "/rinfra/nodes/peer",
            &encode_node(&node("peer")).unwrap(),
            foreign_lease,
        )
        .await
        .unwrap();
        let coordinator = coordinator(ops.clone());

        coordinator
            .set_status("peer", NodeStatus::Draining)
            .await
            .unwrap();

        assert_eq!(ops.lease_of("/rinfra/nodes/peer"), Some(foreign_lease));
    }

    #[tokio::test]
    async fn test_set_status_corrupt_value_returns_key_corrupt() {
        let ops = Arc::new(FakeEtcdOps::new());
        ops.set_raw("/rinfra/nodes/broken", "not json");
        let coordinator = coordinator(ops);

        let err = coordinator
            .set_status("broken", NodeStatus::Draining)
            .await
            .unwrap_err();

        assert_eq!(err.code, ErrorCode::ClusterEtcdKeyCorrupt);
    }

    #[tokio::test]
    async fn test_deregister_owned_node_revokes_lease_and_removes_entry() {
        let ops = Arc::new(FakeEtcdOps::new());
        let coordinator = coordinator(ops.clone());
        let handle = coordinator.register(&node("w1")).await.unwrap();

        coordinator.deregister("w1").await.unwrap();

        assert!(!ops.contains_key("/rinfra/nodes/w1"));
        assert!(!ops.lease_is_live(handle.liveness_token));
        assert!(coordinator.owned_node_ids().await.is_empty());
    }

    #[tokio::test]
    async fn test_deregister_foreign_node_deletes_the_key() {
        let ops = Arc::new(FakeEtcdOps::new());
        let lease = ops.grant_lease(TTL).await.unwrap();
        ops.put_with_lease("/rinfra/nodes/peer", "{}", lease)
            .await
            .unwrap();
        let coordinator = coordinator(ops.clone());

        coordinator.deregister("peer").await.unwrap();

        assert!(!ops.contains_key("/rinfra/nodes/peer"));
        assert_eq!(ops.call_count("delete"), 1);
    }
}