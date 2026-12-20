use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::{AppError, ErrorCode};

/// Canonical metadata keys shared by Rust callers and all language SDKs.
///
/// Rust-side callers must reference these constants rather than inline string
/// literals so the key spelling cannot drift away from the SDK implementations.
pub const METADATA_SERVICE_NAME: &str = "service.name";
pub const METADATA_SERVICE_VERSION: &str = "service.version";
pub const METADATA_SERVICE_ZONE: &str = "service.zone";

/// Wall-clock milliseconds since the Unix epoch.
///
/// Used only for the display-oriented `NodeInfo::last_seen_unix_ms`. Liveness
/// and eviction decisions must use a monotonic clock instead, because this value
/// jumps whenever the system clock is corrected.
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterMode {
    Standalone,
    Cluster,
}

/// Discovery backend selected by `plugins.cluster.backend`.
///
/// `Embedded` is the TCP protocol plus the main node's in-process registry.
/// `Etcd` moves registration and liveness onto etcd leases and discovery onto a
/// prefix watch, which removes the main node from the discovery data path.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterBackend {
    #[default]
    Embedded,
    Etcd,
    /// A plugin supplies discovery and owns any registration or heartbeats.
    External,
}

impl ClusterBackend {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Embedded => "embedded",
            Self::Etcd => "etcd",
            Self::External => "external",
        }
    }

    /// Case-insensitive parse of a backend name.
    ///
    /// An unknown value is a startup error rather than a silent fallback to
    /// `Embedded`: falling back would leave the node registering into a place
    /// nobody reads while reporting itself as healthy.
    pub fn parse(raw: &str) -> Result<Self, AppError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "embedded" => Ok(Self::Embedded),
            "etcd" => Ok(Self::Etcd),
            "external" => Ok(Self::External),
            _ => Err(AppError::new(
                ErrorCode::ClusterBackendUnsupported,
                format!("expected one of embedded|etcd|external, got {raw}"),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Main,
    Worker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Online,
    Offline,
    Draining,
}

impl NodeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Online => "Online",
            Self::Offline => "Offline",
            Self::Draining => "Draining",
        }
    }

    /// Case-insensitive parse of a status value.
    ///
    /// Cross-language SDKs serialize enums with different casing conventions, so
    /// comparison must not depend on case. Unknown input yields
    /// `CLUSTER_NODE_STATUS_INVALID` with the allowed values in the message.
    pub fn parse(raw: &str) -> Result<Self, AppError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "online" => Ok(Self::Online),
            "offline" => Ok(Self::Offline),
            "draining" => Ok(Self::Draining),
            _ => Err(AppError::new(
                ErrorCode::ClusterNodeStatusInvalid,
                format!("expected one of Online|Offline|Draining, got {raw}"),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Endpoint {
    pub protocol: String,
    pub address: String,
}

/// Serde default for [`NodeInfo::status`], kept in sync with the SDK resolvers,
/// which also treat a missing status as healthy.
fn default_node_status() -> NodeStatus {
    NodeStatus::Online
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: String,
    pub role: NodeRole,
    pub endpoints: Vec<Endpoint>,
    pub metadata: HashMap<String, String>,
    /// Defaults to `Online` when absent, matching every language SDK's
    /// resolver. `NodeList` payloads from a main node that predates this field
    /// would otherwise fail to deserialize as a whole, leaving an upgraded
    /// worker with an empty discovery cache.
    #[serde(default = "default_node_status")]
    pub status: NodeStatus,
    /// Wall-clock timestamp of the last successful interaction, for display only.
    /// Never used for eviction decisions; the registry keeps a monotonic
    /// `offline_since` instant for that purpose.
    ///
    /// Defaults to 0 so payloads produced by older peers stay deserializable.
    #[serde(default)]
    pub last_seen_unix_ms: u64,
}

/// Filter applied by [`NodeRegistry::discover`]. `None` fields are ignored.
///
/// Passing filter criteria as a declarative struct (rather than letting each
/// caller hand-write `iter().filter()`) lets backends with server-side query
/// support push the filter down without changing the call convention.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscoveryFilter {
    pub service: Option<String>,
    pub version: Option<String>,
    pub zone: Option<String>,
    pub protocol: Option<String>,
}

impl DiscoveryFilter {
    pub fn service(name: impl Into<String>) -> Self {
        Self {
            service: Some(name.into()),
            ..Self::default()
        }
    }

    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    pub fn with_zone(mut self, zone: impl Into<String>) -> Self {
        self.zone = Some(zone.into());
        self
    }

    pub fn with_protocol(mut self, protocol: impl Into<String>) -> Self {
        self.protocol = Some(protocol.into());
        self
    }

    /// Metadata equality on the `service.*` keys plus a case-insensitive
    /// protocol match against at least one of the node's endpoints.
    pub fn matches(&self, node: &NodeInfo) -> bool {
        if !metadata_matches(&node.metadata, METADATA_SERVICE_NAME, &self.service) {
            return false;
        }
        if !metadata_matches(&node.metadata, METADATA_SERVICE_VERSION, &self.version) {
            return false;
        }
        if !metadata_matches(&node.metadata, METADATA_SERVICE_ZONE, &self.zone) {
            return false;
        }
        if self.protocol.is_some() && !node.endpoints.iter().any(|e| self.protocol_matches(e)) {
            return false;
        }
        true
    }

    /// Case-insensitive protocol match. A filter without a protocol matches any
    /// endpoint.
    pub fn protocol_matches(&self, endpoint: &Endpoint) -> bool {
        match &self.protocol {
            None => true,
            Some(protocol) => endpoint.protocol.eq_ignore_ascii_case(protocol),
        }
    }
}

fn metadata_matches(
    metadata: &HashMap<String, String>,
    key: &str,
    expected: &Option<String>,
) -> bool {
    match expected {
        None => true,
        Some(expected) => metadata.get(key) == Some(expected),
    }
}

/// TCP cluster protocol messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterMessage {
    Register {
        node_id: String,
        role: NodeRole,
        endpoints: Vec<Endpoint>,
        metadata: HashMap<String, String>,
        token: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_context: Option<HashMap<String, String>>,
    },
    RegisterAck {
        success: bool,
        error: Option<String>,
    },
    Deregister {
        node_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_context: Option<HashMap<String, String>>,
    },
    /// Node-initiated status change, used to announce `Draining` before a
    /// graceful shutdown. Peers that predate this variant ignore it, which
    /// degrades to the previous behaviour instead of breaking the connection.
    UpdateStatus {
        node_id: String,
        status: NodeStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_context: Option<HashMap<String, String>>,
    },
    UpdateStatusAck {
        success: bool,
        error: Option<String>,
    },
    ListNodes,
    NodeList {
        nodes: Vec<NodeInfo>,
    },
    Ping,
    Pong,
}

/// Push channel carrying the full node set after every change.
///
/// A `watch` channel rather than a stream of events: subscribers only ever care
/// about the latest view, and a lagging subscriber should skip to the newest
/// snapshot instead of replaying a backlog of individual changes.
pub type NodeWatch = tokio::sync::watch::Receiver<Arc<Vec<NodeInfo>>>;

/// Read-only registry for querying cluster nodes.
#[async_trait]
pub trait NodeRegistry: Send + Sync + 'static {
    async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError>;

    /// Full node set including `Offline` and `Draining` entries.
    ///
    /// This backs observability surfaces such as the admin node list, which must
    /// be able to show unhealthy nodes. Never filter by status here.
    async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError>;

    /// `Online` nodes matching `filter`.
    ///
    /// The default implementation filters `list_nodes()`; backends with
    /// server-side filtering may override it. An empty result is not an error:
    /// callers decide whether "no healthy node" warrants failing.
    async fn discover(&self, filter: &DiscoveryFilter) -> Result<Vec<NodeInfo>, AppError> {
        let nodes = self.list_nodes().await?;
        Ok(nodes
            .into_iter()
            .filter(|n| n.status == NodeStatus::Online && filter.matches(n))
            .collect())
    }

    /// Flattened endpoints of all nodes matching `filter`.
    async fn discover_endpoints(
        &self,
        filter: &DiscoveryFilter,
    ) -> Result<Vec<Endpoint>, AppError> {
        let nodes = self.discover(filter).await?;
        Ok(nodes
            .into_iter()
            .flat_map(|n| n.endpoints)
            .filter(|e| filter.protocol_matches(e))
            .collect())
    }

    /// Subscribes to node set changes.
    ///
    /// `None` means this backend has no push channel and the caller should poll
    /// `list_nodes()` instead. Returning `Option` rather than synthesising a
    /// polling stream keeps the difference visible: a caller that needs
    /// sub-second reaction can tell whether it will actually get it.
    fn watch(&self) -> Option<NodeWatch> {
        None
    }
}

/// Operator-driven status changes, kept apart from [`NodeRegistry`] so read-only
/// views such as the worker-side cache do not have to implement a write path
/// they cannot honour.
///
/// Only nodes that own the authoritative registry (today: the main node) publish
/// this into `AppState`. Its absence is what tells the admin API that this
/// process cannot service a status change.
#[async_trait]
pub trait NodeStatusWriter: Send + Sync + 'static {
    /// Sets a node's status, returning `CLUSTER_NODE_NOT_FOUND` if it is absent.
    async fn set_node_status(&self, node_id: &str, status: NodeStatus) -> Result<(), AppError>;
}

/// Credential returned by [`ServiceRegistrar::register`] and passed back on every
/// [`ServiceRegistrar::keep_alive`].
///
/// `liveness_token` is backend-defined: the etcd backend stores its initial lease id
/// there, the embedded backend leaves it 0. Keeping it opaque avoids giving core
/// an etcd-shaped field that no other backend can populate meaningfully.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrationHandle {
    pub node_id: String,
    pub liveness_token: i64,
}

impl RegistrationHandle {
    /// Handle for backends without a token-based liveness primitive.
    pub fn untokenized(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            liveness_token: 0,
        }
    }
}

/// Write side of the registry: registration, liveness refresh and removal.
///
/// Split out from [`NodeRegistry`] so read-only views such as the worker-side
/// cache are not forced to implement a write path they cannot honour.
/// [`NodeStatusWriter`] is a supertrait because every registrar must also be
/// able to change a node's status, while the admin API keeps depending on the
/// narrower `NodeStatusWriter` alone.
///
/// Extracting this from the TCP frame handler is what makes the discovery
/// backend replaceable: previously "swap the registry" meant "rewrite the TCP
/// server".
#[async_trait]
pub trait ServiceRegistrar: NodeStatusWriter {
    /// Registers a node, or re-registers it idempotently by `node.id`.
    async fn register(&self, node: &NodeInfo) -> Result<RegistrationHandle, AppError>;

    /// Refreshes liveness for a previously registered node.
    ///
    /// Failure must never be reported as success: callers rely on the error to
    /// trigger re-registration, and a node that believes it is registered while
    /// nobody can see it is the hardest failure mode to diagnose.
    async fn keep_alive(&self, handle: &RegistrationHandle) -> Result<(), AppError>;

    /// Removes a node from the registry.
    async fn deregister(&self, node_id: &str) -> Result<(), AppError>;

    /// A connection updating its own registration. Lease-aware backends can
    /// reject stale handles while still allowing administrative updates by ID.
    async fn set_registration_status(
        &self,
        handle: &RegistrationHandle,
        status: NodeStatus,
    ) -> Result<(), AppError> {
        self.set_node_status(&handle.node_id, status).await
    }

    /// Explicit disconnect of this particular registration.
    async fn deregister_registration(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.deregister(&handle.node_id).await
    }

    /// Transport loss of this particular registration.
    async fn on_registration_lost(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.on_connection_lost(&handle.node_id).await
    }

    /// Reports that the transport a registration arrived on is gone.
    ///
    /// Defaults to [`ServiceRegistrar::deregister`], which is what a backend
    /// whose liveness is bound to that transport needs: a lease held on a
    /// client's behalf must not outlive the connection that justified it.
    ///
    /// The embedded backend overrides this to keep the entry visible as
    /// `Offline` until its TTL elapses, because there the entry is the only
    /// record the cluster has of that node, and dropping it immediately would
    /// remove exactly the evidence an operator needs after a crash.
    async fn on_connection_lost(&self, node_id: &str) -> Result<(), AppError> {
        self.deregister(node_id).await
    }
}

/// Health and freshness of the discovery backend itself, as distinct from the
/// health of the nodes it lists.
///
/// The etcd-specific fields are optional so the same shape serves both backends:
/// the embedded backend has no endpoints, namespace or lease to report, and
/// emitting them as nulls would suggest it does.
///
/// Credentials are absent by construction. This struct is returned verbatim by
/// `GET /api/admin/cluster/backend`, so a field that cannot hold a password
/// cannot leak one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackendStatus {
    pub backend: String,
    /// Whether the backend's own dependency is reachable.
    pub healthy: bool,
    /// Whether the discovery view may be outdated. Always `false` for backends
    /// that hold the authoritative data in process.
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoints: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ttl_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sync_unix_ms: Option<u64>,
}

impl ClusterBackendStatus {
    /// Status of the embedded backend: no external dependency, so it is always
    /// reachable and its view is never second-hand.
    pub fn embedded() -> Self {
        Self {
            backend: ClusterBackend::Embedded.as_str().to_string(),
            healthy: true,
            stale: false,
            endpoints: None,
            namespace: None,
            lease_ttl_secs: None,
            last_sync_unix_ms: None,
        }
    }
}

/// Reports the discovery backend's own health.
///
/// Published into `AppState` as a trait object so the admin API and the health
/// aggregate can describe an etcd connection without depending on the etcd
/// implementation — which lives behind an optional feature they must keep
/// compiling without.
pub trait ClusterBackendReporter: Send + Sync + 'static {
    fn backend_status(&self) -> ClusterBackendStatus;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, status: NodeStatus, metadata: &[(&str, &str)]) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![Endpoint {
                protocol: "http".into(),
                address: "10.0.0.1:8081".into(),
            }],
            metadata: metadata
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            status,
            last_seen_unix_ms: 0,
        }
    }

    struct StaticRegistry {
        nodes: Vec<NodeInfo>,
    }

    #[async_trait]
    impl NodeRegistry for StaticRegistry {
        async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError> {
            Ok(self.nodes.iter().find(|n| n.id == node_id).cloned())
        }

        async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError> {
            Ok(self.nodes.clone())
        }
    }

    #[test]
    fn test_cluster_mode() {
        assert_eq!(ClusterMode::Standalone, ClusterMode::Standalone);
        assert_ne!(ClusterMode::Standalone, ClusterMode::Cluster);
    }

    #[test]
    fn test_node_role() {
        assert_eq!(NodeRole::Main, NodeRole::Main);
        assert_ne!(NodeRole::Main, NodeRole::Worker);
    }

    #[test]
    fn test_node_info() {
        let node = NodeInfo {
            id: "node-1".to_string(),
            role: NodeRole::Worker,
            endpoints: vec![Endpoint {
                protocol: "http".into(),
                address: "10.0.0.1:8081".into(),
            }],
            metadata: HashMap::new(),
            status: NodeStatus::Online,
            last_seen_unix_ms: 0,
        };
        assert_eq!(node.id, "node-1");
        assert_eq!(node.role, NodeRole::Worker);
        assert_eq!(node.status, NodeStatus::Online);
        assert_eq!(node.endpoints.len(), 1);
        assert_eq!(node.endpoints[0].protocol, "http");
    }

    #[test]
    fn test_cluster_mode_serde_roundtrip() {
        let json = serde_json::to_string(&ClusterMode::Cluster).unwrap();
        let parsed: ClusterMode = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, ClusterMode::Cluster);
    }

    #[test]
    fn test_node_role_serde_roundtrip() {
        let json = serde_json::to_string(&NodeRole::Worker).unwrap();
        let parsed: NodeRole = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, NodeRole::Worker);
    }

    #[test]
    fn test_cluster_message_serde() {
        let msg = ClusterMessage::Register {
            node_id: "w1".to_string(),
            role: NodeRole::Worker,
            endpoints: vec![],
            metadata: HashMap::new(),
            token: "secret".to_string(),
            trace_context: None,
        };
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: ClusterMessage = serde_json::from_str(&json).unwrap();
        match parsed {
            ClusterMessage::Register { node_id, .. } => assert_eq!(node_id, "w1"),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn test_node_status_as_str_returns_pascal_case() {
        assert_eq!(NodeStatus::Online.as_str(), "Online");
        assert_eq!(NodeStatus::Offline.as_str(), "Offline");
        assert_eq!(NodeStatus::Draining.as_str(), "Draining");
    }

    #[test]
    fn test_node_status_parse_lowercase_returns_ok() {
        assert_eq!(NodeStatus::parse("online").unwrap(), NodeStatus::Online);
        assert_eq!(NodeStatus::parse("OFFLINE").unwrap(), NodeStatus::Offline);
        assert_eq!(NodeStatus::parse("Draining").unwrap(), NodeStatus::Draining);
        assert_eq!(NodeStatus::parse("  online  ").unwrap(), NodeStatus::Online);
    }

    #[test]
    fn test_node_status_parse_unknown_returns_status_invalid_code() {
        let err = NodeStatus::parse("Sleeping").unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterNodeStatusInvalid);
        assert!(err.message.contains("Sleeping"));
        assert!(err.message.contains("Online|Offline|Draining"));
    }

    #[test]
    fn test_node_status_roundtrip_as_str_then_parse() {
        for status in [
            NodeStatus::Online,
            NodeStatus::Offline,
            NodeStatus::Draining,
        ] {
            assert_eq!(NodeStatus::parse(status.as_str()).unwrap(), status);
        }
    }

    #[test]
    fn test_discovery_filter_default_matches_all_nodes() {
        let filter = DiscoveryFilter::default();
        assert!(filter.matches(&node("a", NodeStatus::Online, &[])));
        assert!(filter.matches(&node(
            "b",
            NodeStatus::Offline,
            &[(METADATA_SERVICE_NAME, "api")]
        )));
    }

    #[test]
    fn test_discovery_filter_service_match_returns_true() {
        let filter = DiscoveryFilter::service("api");
        assert!(filter.matches(&node(
            "a",
            NodeStatus::Online,
            &[(METADATA_SERVICE_NAME, "api")]
        )));
    }

    #[test]
    fn test_discovery_filter_service_mismatch_returns_false() {
        let filter = DiscoveryFilter::service("api");
        assert!(!filter.matches(&node(
            "a",
            NodeStatus::Online,
            &[(METADATA_SERVICE_NAME, "worker")]
        )));
    }

    #[test]
    fn test_discovery_filter_missing_metadata_key_returns_false() {
        let filter = DiscoveryFilter::service("api");
        assert!(!filter.matches(&node("a", NodeStatus::Online, &[])));
    }

    #[test]
    fn test_discovery_filter_version_and_zone_are_matched() {
        let filter = DiscoveryFilter::service("api")
            .with_version("1.2")
            .with_zone("cn-east");
        let matching = node(
            "a",
            NodeStatus::Online,
            &[
                (METADATA_SERVICE_NAME, "api"),
                (METADATA_SERVICE_VERSION, "1.2"),
                (METADATA_SERVICE_ZONE, "cn-east"),
            ],
        );
        let wrong_zone = node(
            "b",
            NodeStatus::Online,
            &[
                (METADATA_SERVICE_NAME, "api"),
                (METADATA_SERVICE_VERSION, "1.2"),
                (METADATA_SERVICE_ZONE, "cn-west"),
            ],
        );
        assert!(filter.matches(&matching));
        assert!(!filter.matches(&wrong_zone));
    }

    #[test]
    fn test_discovery_filter_protocol_case_insensitive_returns_true() {
        let filter = DiscoveryFilter::default().with_protocol("HTTP");
        assert!(filter.matches(&node("a", NodeStatus::Online, &[])));
        assert!(filter.protocol_matches(&Endpoint {
            protocol: "http".into(),
            address: "10.0.0.1:1".into(),
        }));
    }

    #[test]
    fn test_discovery_filter_protocol_mismatch_returns_false() {
        let filter = DiscoveryFilter::default().with_protocol("grpc");
        assert!(!filter.matches(&node("a", NodeStatus::Online, &[])));
    }

    #[test]
    fn test_node_info_deserialize_without_last_seen_defaults_zero() {
        let json = r#"{
            "id": "w1",
            "role": "Worker",
            "endpoints": [],
            "metadata": {},
            "status": "Online"
        }"#;
        let parsed: NodeInfo = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.last_seen_unix_ms, 0);
        assert_eq!(parsed.status, NodeStatus::Online);
    }

    #[test]
    fn test_node_info_deserialize_without_status_defaults_online() {
        // Payload shape produced by a main node that predates the `status` field.
        let json = r#"{
            "id": "w1",
            "role": "Worker",
            "endpoints": [],
            "metadata": {}
        }"#;
        let parsed: NodeInfo = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.status, NodeStatus::Online);
        assert_eq!(parsed.last_seen_unix_ms, 0);
    }

    #[test]
    fn test_cluster_message_node_list_from_legacy_main_deserializes() {
        // An upgraded worker must still parse the whole `NodeList` frame when the
        // main node omits `status` / `last_seen_unix_ms`, otherwise the entire
        // discovery cache would stay empty instead of degrading gracefully.
        let json = r#"{
            "NodeList": {
                "nodes": [
                    {
                        "id": "w1",
                        "role": "Worker",
                        "endpoints": [{ "protocol": "http", "address": "127.0.0.1:8081" }],
                        "metadata": { "service.name": "api" }
                    }
                ]
            }
        }"#;
        let parsed: ClusterMessage = serde_json::from_str(json).unwrap();
        match parsed {
            ClusterMessage::NodeList { nodes } => {
                assert_eq!(nodes.len(), 1);
                assert_eq!(nodes[0].id, "w1");
                assert_eq!(nodes[0].status, NodeStatus::Online);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn test_cluster_message_register_from_legacy_worker_deserializes() {
        // Payload shape produced by a worker that predates `trace_context`; the
        // upgraded main node must accept it so old workers keep registering.
        let json = r#"{
            "Register": {
                "node_id": "w1",
                "role": "Worker",
                "endpoints": [],
                "metadata": {},
                "token": "t"
            }
        }"#;
        let parsed: ClusterMessage = serde_json::from_str(json).unwrap();
        match parsed {
            ClusterMessage::Register {
                node_id,
                trace_context,
                ..
            } => {
                assert_eq!(node_id, "w1");
                assert!(trace_context.is_none());
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn test_cluster_message_update_status_serde_roundtrip() {
        let msg = ClusterMessage::UpdateStatus {
            node_id: "w1".to_string(),
            status: NodeStatus::Draining,
            trace_context: None,
        };
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: ClusterMessage = serde_json::from_str(&json).unwrap();
        match parsed {
            ClusterMessage::UpdateStatus {
                node_id, status, ..
            } => {
                assert_eq!(node_id, "w1");
                assert_eq!(status, NodeStatus::Draining);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn test_cluster_message_update_status_ack_serde_roundtrip() {
        let msg = ClusterMessage::UpdateStatusAck {
            success: false,
            error: Some("CLUSTER_NODE_NOT_FOUND".to_string()),
        };
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: ClusterMessage = serde_json::from_str(&json).unwrap();
        match parsed {
            ClusterMessage::UpdateStatusAck { success, error } => {
                assert!(!success);
                assert_eq!(error.unwrap(), "CLUSTER_NODE_NOT_FOUND");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[tokio::test]
    async fn test_discover_default_impl_excludes_non_online_nodes() {
        let registry = StaticRegistry {
            nodes: vec![
                node("online", NodeStatus::Online, &[]),
                node("offline", NodeStatus::Offline, &[]),
                node("draining", NodeStatus::Draining, &[]),
            ],
        };
        let found = registry
            .discover(&DiscoveryFilter::default())
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "online");
        // list_nodes() keeps the full set for observability.
        assert_eq!(registry.list_nodes().await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn test_discover_endpoints_filters_by_protocol() {
        let mut grpc_node = node("grpc", NodeStatus::Online, &[]);
        grpc_node.endpoints = vec![
            Endpoint {
                protocol: "grpc".into(),
                address: "10.0.0.2:9090".into(),
            },
            Endpoint {
                protocol: "http".into(),
                address: "10.0.0.2:8080".into(),
            },
        ];
        let registry = StaticRegistry {
            nodes: vec![grpc_node],
        };
        let filter = DiscoveryFilter::default().with_protocol("grpc");
        let endpoints = registry.discover_endpoints(&filter).await.unwrap();
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints[0].address, "10.0.0.2:9090");
    }

    #[test]
    fn test_now_unix_ms_is_nonzero() {
        assert!(now_unix_ms() > 0);
    }

    #[test]
    fn test_cluster_backend_parse_lowercase_returns_ok() {
        assert_eq!(
            ClusterBackend::parse("embedded").unwrap(),
            ClusterBackend::Embedded
        );
        assert_eq!(ClusterBackend::parse("etcd").unwrap(), ClusterBackend::Etcd);
    }

    #[test]
    fn test_cluster_backend_parse_mixed_case_returns_ok() {
        assert_eq!(
            ClusterBackend::parse("  Embedded ").unwrap(),
            ClusterBackend::Embedded
        );
        assert_eq!(ClusterBackend::parse("ETCD").unwrap(), ClusterBackend::Etcd);
    }

    #[test]
    fn test_cluster_backend_parse_unknown_returns_backend_unsupported() {
        let err = ClusterBackend::parse("consul").unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterBackendUnsupported);
        assert!(err.message.contains("consul"));
        assert!(err.message.contains("embedded|etcd"));
    }

    #[test]
    fn test_cluster_backend_default_is_embedded() {
        assert_eq!(ClusterBackend::default(), ClusterBackend::Embedded);
    }

    #[test]
    fn test_cluster_backend_roundtrip_as_str_then_parse() {
        for backend in [
            ClusterBackend::Embedded,
            ClusterBackend::Etcd,
            ClusterBackend::External,
        ] {
            assert_eq!(ClusterBackend::parse(backend.as_str()).unwrap(), backend);
        }
    }

    #[test]
    fn test_cluster_backend_serde_uses_lowercase() {
        let json = serde_json::to_string(&ClusterBackend::Etcd).unwrap();
        assert_eq!(json, "\"etcd\"");
        let parsed: ClusterBackend = serde_json::from_str("\"embedded\"").unwrap();
        assert_eq!(parsed, ClusterBackend::Embedded);
    }

    #[test]
    fn test_registration_handle_untokenized_has_zero_token() {
        let handle = RegistrationHandle::untokenized("w1");
        assert_eq!(handle.node_id, "w1");
        assert_eq!(handle.liveness_token, 0);
    }

    #[test]
    fn test_node_registry_watch_default_returns_none() {
        // Backends without a push channel must say so rather than pretend, so a
        // caller can tell whether it will get sub-second reaction.
        let registry = StaticRegistry { nodes: vec![] };
        assert!(registry.watch().is_none());
    }
}
