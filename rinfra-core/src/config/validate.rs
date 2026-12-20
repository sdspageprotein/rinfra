//! Startup-time configuration validation.
//!
//! serde fills in defaults for missing keys, but it cannot reject a value that
//! parses fine and is still unusable — most importantly `0` for intervals,
//! capacities and pool sizes. Those values used to surface much later as a
//! busy loop, a channel that accepts nothing, or a pool that hands out no
//! connections. Checking them once at startup turns each into an immediate,
//! named failure.

use std::fmt::Display;

use tracing::warn;

use crate::config::{ListenerProtocol, MqBackend, RinfraConfig};
use crate::error::{AppError, ErrorCode};

/// Validates semantic constraints that serde cannot express.
///
/// Every violation is collected before returning, so one round of fixes can
/// clear all of them instead of surfacing them one restart at a time.
pub fn validate(config: &RinfraConfig) -> Result<(), AppError> {
    validate_selected(config, |_| true, true)
}

/// Validate only selected built-ins. Replacements validate their own settings
/// through Plugin::validate. Embedded hosts can omit listener/cluster checks.
pub fn validate_selected(
    config: &RinfraConfig,
    selected: impl Fn(&str) -> bool,
    application: bool,
) -> Result<(), AppError> {
    let mut issues = Vec::new();

    validate_backends(config, &mut issues, &selected);
    if application {
        validate_net(config, &mut issues);
        validate_cluster(config, &mut issues);
    }
    validate_mq(config, &mut issues, &selected);
    validate_timer(config, &mut issues, &selected);
    validate_store(config, &mut issues, &selected);
    validate_ratelimit(config, &mut issues, &selected);

    if issues.is_empty() {
        return Ok(());
    }

    warn!(
        issues = issues.len(),
        "configuration validation failed, refusing to start"
    );
    Err(AppError::new(
        ErrorCode::ConfigValidationFailed,
        issues.join("; "),
    ))
}

/// Records a violation for any value that is not strictly positive. `path` is
/// the full dotted config path so the operator can find the key directly.
fn require_positive<T>(path: &str, value: T, issues: &mut Vec<String>)
where
    T: Default + PartialOrd + Display,
{
    if value <= T::default() {
        issues.push(format!("{path} must be greater than 0, got {value}"));
    }
}

fn validate_backends(
    config: &RinfraConfig,
    issues: &mut Vec<String>,
    selected: &impl Fn(&str) -> bool,
) {
    let plugins = &config.plugins;
    // Names may be supplied by custom plugins. Resolve them after plugin build.
    for (path, name) in [
        ("store", &plugins.store.default),
        ("cache", &plugins.cache.default),
        ("ratelimit", &plugins.ratelimit.default),
    ] {
        if name.as_ref().is_some_and(|name| name.trim().is_empty()) {
            issues.push(format!("plugins.{path}.default cannot be empty"));
        }
    }
    for (path, enabled, backend) in [
        (
            "file_store.backend",
            plugins.file_store.enabled,
            &plugins.file_store.backend,
        ),
        (
            "audit.backend",
            plugins.audit.enabled,
            &plugins.audit.backend,
        ),
        ("timer.engine", plugins.timer.enabled, &plugins.timer.engine),
    ] {
        if enabled && backend.trim().is_empty() {
            issues.push(format!("plugins.{path} cannot be empty"));
        }
    }
    let cache = &plugins.cache;
    if selected("cache.multilevel")
        && cache.multilevel.enabled
        && !((cache.memory.enabled || cache.multilevel.isolated_l1) && cache.redis.enabled)
    {
        issues.push("plugins.cache.multilevel requires memory and redis".into());
    }
    if selected("cache.redis")
        && cache.redis.enabled
        && !cache
            .redis
            .namespace
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
    {
        issues.push(
            "plugins.cache.redis.namespace accepts only ASCII letters, digits, '-' and '_'".into(),
        );
    }
    if selected("cache.multilevel") && cache.multilevel.enabled {
        require_positive(
            "plugins.cache.multilevel.l1_max_capacity",
            cache.multilevel.l1_max_capacity,
            issues,
        );
        require_positive(
            "plugins.cache.multilevel.l1_ttl_secs",
            cache.multilevel.l1_ttl_secs,
            issues,
        );
    }
    if selected("crypto.rotating_key") && plugins.crypto.rotating.enabled {
        require_positive(
            "plugins.crypto.rotating.max_key_versions",
            plugins.crypto.rotating.max_key_versions,
            issues,
        );
    }
}

/// Only http listeners with websockets turned on are checked; the ws block of
/// a tcp listener, or of an http listener with `ws.enabled: false`, is inert.
fn validate_net(config: &RinfraConfig, issues: &mut Vec<String>) {
    let health = &config.plugins.health;
    if health.enabled {
        let mut paths = std::collections::HashSet::new();
        for path in [&health.path, &health.liveness_path, &health.readiness_path] {
            if !path.starts_with('/')
                || path.contains(['{', '}', '?', '#', '*', ':'])
                || !paths.insert(path)
            {
                issues.push(format!("invalid or duplicate health path '{path}'"));
            }
        }
        for name in &health.listeners {
            if !config
                .plugins
                .net
                .listeners
                .iter()
                .any(|l| l.protocol == ListenerProtocol::Http && l.name == *name)
            {
                issues.push(format!("unknown health HTTP listener '{name}'"));
            }
        }
    }
    let mut names = std::collections::HashSet::new();
    for listener in &config.plugins.net.listeners {
        if listener.name.trim().is_empty()
            || !names.insert(&listener.name)
            || listener.name == "__plugin__"
        {
            issues.push(format!(
                "invalid or duplicate listener name '{}'",
                listener.name
            ));
        }
        if listener.bind.trim().is_empty() {
            issues.push(format!("listener '{}' needs a bind address", listener.name));
        }
        if listener.protocol != ListenerProtocol::Http {
            continue;
        }
        let Some(http) = listener.http.as_ref() else {
            continue;
        };
        if !http.ws.enabled {
            continue;
        }
        // The listener name is part of the path because a config may define
        // several http listeners, each with its own ws block.
        let prefix = format!("plugins.net.listeners[{}].ws", listener.name);
        require_positive(
            &format!("{prefix}.ping_interval_secs"),
            http.ws.ping_interval_secs,
            issues,
        );
        require_positive(
            &format!("{prefix}.ping_timeout_secs"),
            http.ws.ping_timeout_secs,
            issues,
        );
    }
}

fn validate_cluster(config: &RinfraConfig, issues: &mut Vec<String>) {
    let cluster = &config.plugins.cluster;
    if cluster.mode == "standalone" {
        return;
    }

    if !cluster.is_cluster() {
        issues.push("plugins.cluster.mode must be standalone or cluster".into());
    }
    if cluster.is_external() {
        return;
    }
    if !cluster.is_worker() && !cluster.is_main() {
        issues.push("plugins.cluster.role must be main or worker".into());
    }
    if cluster.is_main() || cluster.backend.trim().eq_ignore_ascii_case("embedded") {
        if cluster.cluster_token.trim().is_empty() {
            issues.push("plugins.cluster.cluster_token is required for cluster TCP".into());
        }
        if cluster.main_address.trim().is_empty() {
            issues.push("plugins.cluster.main_address is required for cluster TCP".into());
        }
    }
    require_positive(
        "plugins.cluster.ping_interval_secs",
        cluster.ping_interval_secs,
        issues,
    );

    if cluster.backend.trim().eq_ignore_ascii_case("etcd") {
        require_positive(
            "plugins.cluster.etcd.lease_ttl_secs",
            cluster.etcd.lease_ttl_secs,
            issues,
        );
    }
}

/// `MemoryMqConfig` has no `enabled` flag of its own: the in-memory bus is
/// active exactly when it is the selected backend.
fn validate_mq(config: &RinfraConfig, issues: &mut Vec<String>, selected: &impl Fn(&str) -> bool) {
    if selected("mq.redis_streams") && config.plugins.mq.backend == MqBackend::RedisStreams {
        let streams = &config.plugins.mq.redis_streams;
        require_positive(
            "plugins.mq.redis_streams.batch_size",
            streams.batch_size,
            issues,
        );
        require_positive(
            "plugins.mq.redis_streams.claim_idle_ms",
            streams.claim_idle_ms,
            issues,
        );
    }
    if !selected("mq.memory") || config.plugins.mq.backend != MqBackend::Memory {
        return;
    }
    require_positive(
        "plugins.mq.memory.channel_capacity",
        config.plugins.mq.memory.channel_capacity,
        issues,
    );
}

fn validate_timer(
    config: &RinfraConfig,
    issues: &mut Vec<String>,
    selected: &impl Fn(&str) -> bool,
) {
    if !selected("timer.simple")
        || !config.plugins.timer.enabled
        || config.plugins.timer.engine != "simple"
    {
        return;
    }
    require_positive(
        "plugins.timer.simple.max_concurrent",
        config.plugins.timer.simple.max_concurrent,
        issues,
    );
}

fn validate_store(
    config: &RinfraConfig,
    issues: &mut Vec<String>,
    selected: &impl Fn(&str) -> bool,
) {
    let store = &config.plugins.store;
    if selected("store.postgres") && store.postgres.enabled {
        require_positive(
            "plugins.store.postgres.max_connections",
            store.postgres.max_connections,
            issues,
        );
    }
    if selected("store.mysql") && store.mysql.enabled {
        require_positive(
            "plugins.store.mysql.max_connections",
            store.mysql.max_connections,
            issues,
        );
    }
    if selected("store.sqlite") && store.sqlite.enabled {
        require_positive(
            "plugins.store.sqlite.max_connections",
            store.sqlite.max_connections,
            issues,
        );
    }
}

fn validate_ratelimit(
    config: &RinfraConfig,
    issues: &mut Vec<String>,
    selected: &impl Fn(&str) -> bool,
) {
    let ratelimit = &config.plugins.ratelimit;
    if selected("ratelimit.memory") && ratelimit.memory.enabled {
        require_positive(
            "plugins.ratelimit.memory.requests_per_second",
            ratelimit.memory.requests_per_second,
            issues,
        );
        require_positive(
            "plugins.ratelimit.memory.burst_size",
            ratelimit.memory.burst_size,
            issues,
        );
        require_positive(
            "plugins.ratelimit.memory.max_keys",
            ratelimit.memory.max_keys,
            issues,
        );
        require_positive(
            "plugins.ratelimit.memory.idle_ttl_secs",
            ratelimit.memory.idle_ttl_secs,
            issues,
        );
    }
    if selected("ratelimit.redis") && ratelimit.redis.enabled {
        require_positive(
            "plugins.ratelimit.redis.requests_per_second",
            ratelimit.redis.requests_per_second,
            issues,
        );
        if ratelimit.redis.algorithm == super::RedisRateLimitAlgorithm::TokenBucket {
            require_positive(
                "plugins.ratelimit.redis.burst_size",
                ratelimit.redis.burst_size,
                issues,
            );
        }
        require_positive(
            "plugins.ratelimit.redis.window_secs",
            ratelimit.redis.window_secs,
            issues,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{HttpListenerOptions, ListenerConfig};

    fn http_listener(name: &str, ws_enabled: bool) -> ListenerConfig {
        let mut http = HttpListenerOptions::default();
        http.ws.enabled = ws_enabled;
        ListenerConfig {
            name: name.to_string(),
            protocol: ListenerProtocol::Http,
            bind: "0.0.0.0:8080".to_string(),
            http: Some(http),
            tcp: None,
        }
    }

    #[test]
    fn cluster_tcp_requires_a_token_and_valid_role() {
        let mut config = RinfraConfig::default();
        config.plugins.cluster.mode = "cluster".into();
        config.plugins.cluster.main_address = "127.0.0.1:9000".into();
        assert!(
            validate(&config)
                .unwrap_err()
                .message
                .contains("cluster_token")
        );
        config.plugins.cluster.cluster_token = "test".into();
        config.plugins.cluster.role = "typo".into();
        assert!(
            validate(&config)
                .unwrap_err()
                .message
                .contains("cluster.role")
        );
    }

    #[test]
    fn independent_backends_can_coexist_and_multilevel_requires_both_layers() {
        let mut config = RinfraConfig::default();
        config.plugins.cache.redis.enabled = true;
        config.plugins.store.postgres.enabled = true;
        config.plugins.store.mysql.enabled = true;
        config.plugins.ratelimit.memory.enabled = true;
        config.plugins.ratelimit.redis.enabled = true;
        validate(&config).unwrap();
        config.plugins.cache.multilevel.enabled = true;
        validate(&config).unwrap();
        config.plugins.cache.memory.enabled = false;
        assert!(validate(&config).unwrap_err().message.contains("multilevel"));
    }

    #[test]
    fn test_validate_default_config_returns_ok() {
        assert!(validate(&RinfraConfig::default()).is_ok());
    }

    #[test]
    fn test_validate_zero_ws_ping_interval_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        let mut listener = http_listener("main", true);
        listener.http.as_mut().unwrap().ws.ping_interval_secs = 0;
        config.plugins.net.listeners.push(listener);

        let err = validate(&config).unwrap_err();
        assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
        assert!(
            err.message
                .contains("plugins.net.listeners[main].ws.ping_interval_secs"),
            "message should carry the full path, got: {}",
            err.message
        );
        assert!(err.message.contains("must be greater than 0, got 0"));
    }

    #[test]
    fn test_validate_zero_ws_ping_timeout_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        let mut listener = http_listener("main", true);
        listener.http.as_mut().unwrap().ws.ping_timeout_secs = 0;
        config.plugins.net.listeners.push(listener);

        let err = validate(&config).unwrap_err();
        assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
        assert!(err.message.contains("ws.ping_timeout_secs"));
    }

    #[test]
    fn test_validate_ws_disabled_allows_zero_values() {
        let mut config = RinfraConfig::default();
        let mut listener = http_listener("main", false);
        let ws = &mut listener.http.as_mut().unwrap().ws;
        ws.ping_interval_secs = 0;
        ws.ping_timeout_secs = 0;
        config.plugins.net.listeners.push(listener);

        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_tcp_listener_ignores_ws_block() {
        let mut config = RinfraConfig::default();
        let mut listener = http_listener("tcp-main", true);
        listener.protocol = ListenerProtocol::Tcp;
        listener.http.as_mut().unwrap().ws.ping_interval_secs = 0;
        config.plugins.net.listeners.push(listener);

        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_multiple_listeners_message_names_the_offender() {
        let mut config = RinfraConfig::default();
        config.plugins.net.listeners.push(http_listener("public", true));
        let mut internal = http_listener("internal", true);
        internal.http.as_mut().unwrap().ws.ping_interval_secs = 0;
        config.plugins.net.listeners.push(internal);

        let err = validate(&config).unwrap_err();
        assert!(
            err.message
                .contains("plugins.net.listeners[internal].ws.ping_interval_secs"),
            "message should name the offending listener, got: {}",
            err.message
        );
        assert!(
            !err.message.contains("[public]"),
            "the healthy listener should not appear, got: {}",
            err.message
        );
    }

    #[test]
    fn test_validate_zero_cluster_ping_interval_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        config.plugins.cluster.mode = "cluster".to_string();
        config.plugins.cluster.ping_interval_secs = 0;

        let err = validate(&config).unwrap_err();
        assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
        assert!(err.message.contains("plugins.cluster.ping_interval_secs"));
    }

    #[test]
    fn test_validate_standalone_cluster_allows_zero_ping_interval() {
        let mut config = RinfraConfig::default();
        config.plugins.cluster.ping_interval_secs = 0;
        assert_eq!(config.plugins.cluster.mode, "standalone");
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_zero_etcd_lease_ttl_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        config.plugins.cluster.mode = "cluster".to_string();
        config.plugins.cluster.backend = "etcd".to_string();
        config.plugins.cluster.etcd.lease_ttl_secs = 0;

        let err = validate(&config).unwrap_err();
        assert!(err.message.contains("plugins.cluster.etcd.lease_ttl_secs"));
    }

    #[test]
    fn test_validate_embedded_backend_allows_zero_etcd_lease_ttl() {
        let mut config = RinfraConfig::default();
        config.plugins.cluster.mode = "cluster".to_string();
        config.plugins.cluster.etcd.lease_ttl_secs = 0;
        config.plugins.cluster.cluster_token = "test".into();
        config.plugins.cluster.main_address = "127.0.0.1:9000".into();
        assert_eq!(config.plugins.cluster.backend, "embedded");
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_zero_mq_channel_capacity_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        assert_eq!(config.plugins.mq.backend, MqBackend::Memory);
        config.plugins.mq.memory.channel_capacity = 0;

        let err = validate(&config).unwrap_err();
        assert!(err.message.contains("plugins.mq.memory.channel_capacity"));
    }

    #[test]
    fn test_validate_other_mq_backend_allows_zero_channel_capacity() {
        let mut config = RinfraConfig::default();
        config.plugins.mq.backend = MqBackend::None;
        config.plugins.mq.memory.channel_capacity = 0;
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_zero_timer_max_concurrent_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        config.plugins.timer.enabled = true;
        config.plugins.timer.simple.max_concurrent = 0;

        let err = validate(&config).unwrap_err();
        assert!(err.message.contains("plugins.timer.simple.max_concurrent"));
    }

    #[test]
    fn test_validate_disabled_timer_allows_zero_max_concurrent() {
        let mut config = RinfraConfig::default();
        config.plugins.timer.simple.max_concurrent = 0;
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_zero_store_max_connections_returns_validation_failed() {
        for (label, apply) in [
            (
                "plugins.store.postgres.max_connections",
                (|c: &mut RinfraConfig| {
                    c.plugins.store.postgres.enabled = true;
                    c.plugins.store.postgres.max_connections = 0;
                }) as fn(&mut RinfraConfig),
            ),
            ("plugins.store.mysql.max_connections", |c| {
                c.plugins.store.mysql.enabled = true;
                c.plugins.store.mysql.max_connections = 0;
            }),
            ("plugins.store.sqlite.max_connections", |c| {
                c.plugins.store.sqlite.enabled = true;
                c.plugins.store.sqlite.max_connections = 0;
            }),
        ] {
            let mut config = RinfraConfig::default();
            apply(&mut config);
            let err = validate(&config).unwrap_err();
            assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
            assert!(
                err.message.contains(label),
                "expected {label} in message, got: {}",
                err.message
            );
        }
    }

    #[test]
    fn test_validate_disabled_store_backends_allow_zero_max_connections() {
        let mut config = RinfraConfig::default();
        config.plugins.store.postgres.max_connections = 0;
        config.plugins.store.mysql.max_connections = 0;
        config.plugins.store.sqlite.max_connections = 0;
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_zero_memory_ratelimit_fields_return_validation_failed() {
        for (label, apply) in [
            (
                "plugins.ratelimit.memory.requests_per_second",
                (|c: &mut RinfraConfig| c.plugins.ratelimit.memory.requests_per_second = 0)
                    as fn(&mut RinfraConfig),
            ),
            ("plugins.ratelimit.memory.burst_size", |c| {
                c.plugins.ratelimit.memory.burst_size = 0
            }),
            ("plugins.ratelimit.memory.max_keys", |c| {
                c.plugins.ratelimit.memory.max_keys = 0
            }),
            ("plugins.ratelimit.memory.idle_ttl_secs", |c| {
                c.plugins.ratelimit.memory.idle_ttl_secs = 0
            }),
        ] {
            let mut config = RinfraConfig::default();
            config.plugins.ratelimit.memory.enabled = true;
            apply(&mut config);
            let err = validate(&config).unwrap_err();
            assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
            assert!(
                err.message.contains(label),
                "expected {label} in message, got: {}",
                err.message
            );
        }
    }

    #[test]
    fn test_validate_disabled_memory_ratelimit_allows_zero_values() {
        let mut config = RinfraConfig::default();
        config.plugins.ratelimit.memory.requests_per_second = 0;
        config.plugins.ratelimit.memory.burst_size = 0;
        config.plugins.ratelimit.memory.max_keys = 0;
        config.plugins.ratelimit.memory.idle_ttl_secs = 0;
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_zero_redis_ratelimit_window_returns_validation_failed() {
        let mut config = RinfraConfig::default();
        config.plugins.ratelimit.redis.enabled = true;
        config.plugins.ratelimit.redis.window_secs = 0;

        let err = validate(&config).unwrap_err();
        assert!(err.message.contains("plugins.ratelimit.redis.window_secs"));
    }

    #[test]
    fn test_validate_disabled_redis_ratelimit_allows_zero_window() {
        let mut config = RinfraConfig::default();
        config.plugins.ratelimit.redis.window_secs = 0;
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_validate_reports_every_violation_in_one_message() {
        let mut config = RinfraConfig::default();
        config.plugins.timer.enabled = true;
        config.plugins.timer.simple.max_concurrent = 0;
        config.plugins.ratelimit.memory.enabled = true;
        config.plugins.ratelimit.memory.burst_size = 0;
        config.plugins.mq.memory.channel_capacity = 0;

        let err = validate(&config).unwrap_err();
        assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
        for label in [
            "plugins.timer.simple.max_concurrent",
            "plugins.ratelimit.memory.burst_size",
            "plugins.mq.memory.channel_capacity",
        ] {
            assert!(
                err.message.contains(label),
                "expected {label} in the combined message, got: {}",
                err.message
            );
        }
    }
}