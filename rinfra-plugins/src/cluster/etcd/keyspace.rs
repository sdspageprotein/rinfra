//! Key layout for etcd-backed node entries.
//!
//! One place decides how a `node_id` maps to an etcd key and how a `NodeInfo`
//! maps to a value. Registration, discovery and the watch loop all route through
//! here, so a change to the layout cannot leave one of them writing where the
//! others are not looking.

use rinfra_core::cluster::NodeInfo;
use rinfra_core::error::{AppError, ErrorCode};

/// Namespace used when the configuration leaves it empty.
pub(crate) const DEFAULT_NAMESPACE: &str = "/rinfra";

/// Path segment holding node entries, appended to the namespace.
const NODES_SEGMENT: &str = "nodes";

/// Normalizes a configured namespace to exactly one leading slash and no
/// trailing slash.
///
/// Without normalization, `/rinfra`, `rinfra` and `/rinfra/` would produce three
/// mutually invisible clusters on the same etcd, and the failure would look like
/// "registration succeeded but nobody sees me".
pub(crate) fn normalize_namespace(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return DEFAULT_NAMESPACE.to_string();
    }
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

/// Prefix covering every node entry of one cluster. Always ends with `/` so a
/// prefix read cannot pick up a sibling namespace such as `/rinfra/nodes-old`.
pub(crate) fn nodes_prefix(namespace: &str) -> String {
    format!("{}/{NODES_SEGMENT}/", normalize_namespace(namespace))
}

/// Key holding one node's entry.
pub(crate) fn node_key(namespace: &str, node_id: &str) -> String {
    format!("{}{node_id}", nodes_prefix(namespace))
}

/// Operator intent survives lease loss and stays outside discovery watches.
pub(crate) fn desired_status_key(namespace: &str, node_id: &str) -> String {
    format!(
        "{}/desired-status/{node_id}",
        normalize_namespace(namespace)
    )
}

/// Extracts the `node_id` from a key, or `None` when the key does not belong to
/// `prefix`.
///
/// Returning `Option` rather than a lossy `String` lets the watch loop ignore
/// keys from another namespace instead of inserting a garbage node id into the
/// mirror.
pub(crate) fn node_id_from_key<'a>(prefix: &str, key: &'a str) -> Option<&'a str> {
    let id = key.strip_prefix(prefix)?;
    if id.is_empty() || id.contains('/') {
        // Nested keys are not node entries; a bare prefix is not a node either.
        return None;
    }
    Some(id)
}

/// Serializes a node entry.
pub(crate) fn encode_node(node: &NodeInfo) -> Result<String, AppError> {
    serde_json::to_string(node).map_err(|e| {
        AppError::with_source(
            ErrorCode::ClusterEtcdKeyCorrupt,
            format!("cannot encode node {} for etcd", node.id),
            e,
        )
    })
}

/// Deserializes a node entry.
///
/// The value uses the same `NodeInfo` as the TCP protocol, so the "missing
/// status means Online" compatibility rule applies here for free rather than
/// needing a second default-value implementation that could drift.
pub(crate) fn decode_node(key: &str, value: &str) -> Result<NodeInfo, AppError> {
    serde_json::from_str(value).map_err(|e| {
        AppError::new(
            ErrorCode::ClusterEtcdKeyCorrupt,
            format!("etcd key {key} does not hold a valid node entry: {e}"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::{Endpoint, NodeRole, NodeStatus};
    use std::collections::HashMap;

    fn node(id: &str) -> NodeInfo {
        NodeInfo {
            id: id.to_string(),
            role: NodeRole::Worker,
            endpoints: vec![Endpoint {
                protocol: "http".into(),
                address: "10.0.0.1:8081".into(),
            }],
            metadata: HashMap::new(),
            status: NodeStatus::Online,
            last_seen_unix_ms: 42,
        }
    }

    #[test]
    fn test_normalize_namespace_missing_leading_slash_adds_it() {
        assert_eq!(normalize_namespace("rinfra/prod"), "/rinfra/prod");
    }

    #[test]
    fn test_normalize_namespace_trailing_slash_is_stripped() {
        assert_eq!(normalize_namespace("/rinfra/prod/"), "/rinfra/prod");
        assert_eq!(normalize_namespace("/rinfra///"), "/rinfra");
    }

    #[test]
    fn test_normalize_namespace_empty_returns_default() {
        assert_eq!(normalize_namespace(""), DEFAULT_NAMESPACE);
        assert_eq!(normalize_namespace("   "), DEFAULT_NAMESPACE);
        assert_eq!(normalize_namespace("/"), DEFAULT_NAMESPACE);
    }

    #[test]
    fn test_node_key_composes_namespace_and_node_id() {
        assert_eq!(node_key("/rinfra", "worker-1"), "/rinfra/nodes/worker-1");
        // Un-normalized input must land on the same key as normalized input.
        assert_eq!(node_key("rinfra/", "worker-1"), "/rinfra/nodes/worker-1");
    }

    #[test]
    fn test_nodes_prefix_ends_with_slash() {
        assert_eq!(nodes_prefix("/rinfra"), "/rinfra/nodes/");
    }

    #[test]
    fn test_node_id_from_key_returns_id_for_matching_prefix() {
        let prefix = nodes_prefix("/rinfra");
        assert_eq!(
            node_id_from_key(&prefix, "/rinfra/nodes/worker-1"),
            Some("worker-1")
        );
    }

    #[test]
    fn test_node_id_from_key_foreign_prefix_returns_none() {
        let prefix = nodes_prefix("/rinfra");
        assert_eq!(node_id_from_key(&prefix, "/other/nodes/worker-1"), None);
        // A sibling namespace sharing a textual prefix must not match either.
        assert_eq!(node_id_from_key(&prefix, "/rinfra/nodes-old/w1"), None);
        // The bare prefix is not a node entry.
        assert_eq!(node_id_from_key(&prefix, "/rinfra/nodes/"), None);
        // Nested keys under a node id are not node entries.
        assert_eq!(node_id_from_key(&prefix, "/rinfra/nodes/w1/extra"), None);
    }

    #[test]
    fn test_encode_then_decode_node_roundtrips() {
        let encoded = encode_node(&node("w1")).unwrap();
        let decoded = decode_node("/rinfra/nodes/w1", &encoded).unwrap();
        assert_eq!(decoded.id, "w1");
        assert_eq!(decoded.status, NodeStatus::Online);
        assert_eq!(decoded.last_seen_unix_ms, 42);
        assert_eq!(decoded.endpoints.len(), 1);
    }

    #[test]
    fn test_decode_node_value_invalid_json_returns_key_corrupt() {
        let err = decode_node("/rinfra/nodes/w1", "not json").unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterEtcdKeyCorrupt);
        assert!(
            err.message.contains("/rinfra/nodes/w1"),
            "message must name the offending key, got: {}",
            err.message
        );
    }

    #[test]
    fn test_decode_node_value_without_status_defaults_online() {
        // Same compatibility rule the TCP protocol relies on: an entry written by
        // a build that predates `status` must still deserialize.
        let value = r#"{"id":"w1","role":"Worker","endpoints":[],"metadata":{}}"#;
        let decoded = decode_node("/rinfra/nodes/w1", value).unwrap();
        assert_eq!(decoded.status, NodeStatus::Online);
        assert_eq!(decoded.last_seen_unix_ms, 0);
    }
}