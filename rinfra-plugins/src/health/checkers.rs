use std::sync::Arc;

use async_trait::async_trait;
use rinfra_core::cache::Cache;
use rinfra_core::cluster::ClusterBackendReporter;
use rinfra_core::error::ErrorCode;
use rinfra_core::mq::MessageBus;
use rinfra_core::plugin::{HealthCheckResult, HealthCheckable};
use rinfra_core::store::Store;

/// Health checker for [`Store`] (database connections).
pub struct StoreHealthChecker {
    name: String,
    store: Arc<dyn Store>,
}

impl StoreHealthChecker {
    pub fn new(name: impl Into<String>, store: Arc<dyn Store>) -> Self {
        Self {
            name: name.into(),
            store,
        }
    }
}

#[async_trait]
impl HealthCheckable for StoreHealthChecker {
    fn name(&self) -> &str {
        &self.name
    }

    async fn check(&self) -> HealthCheckResult {
        match self.store.health_check().await {
            Ok(true) => HealthCheckResult::healthy(),
            Ok(false) => HealthCheckResult::unhealthy("health check returned false"),
            Err(e) => HealthCheckResult::unhealthy(e.to_string()),
        }
    }
}

/// Health checker for [`Cache`] backends.
pub struct CacheHealthChecker {
    name: String,
    cache: Arc<dyn Cache>,
}

impl CacheHealthChecker {
    pub fn new(name: impl Into<String>, cache: Arc<dyn Cache>) -> Self {
        Self {
            name: name.into(),
            cache,
        }
    }
}

#[async_trait]
impl HealthCheckable for CacheHealthChecker {
    fn name(&self) -> &str {
        &self.name
    }

    async fn check(&self) -> HealthCheckResult {
        match self.cache.exists("__health_probe__").await {
            Ok(_) => HealthCheckResult::healthy(),
            Err(e) => HealthCheckResult::unhealthy(e.to_string()),
        }
    }
}

/// Health checker for the etcd discovery backend.
///
/// Depends on [`ClusterBackendReporter`] rather than on the etcd client, so this
/// file keeps compiling in builds without the `cluster-etcd` feature. Freshness of
/// the watch mirror is the signal: the watch stream is already the most sensitive
/// detector of a broken etcd connection this process has, and a probe request
/// would only add a second opinion that can disagree with it.
pub struct EtcdHealthChecker {
    reporter: Arc<dyn ClusterBackendReporter>,
}

impl EtcdHealthChecker {
    pub fn new(reporter: Arc<dyn ClusterBackendReporter>) -> Self {
        Self { reporter }
    }
}

#[async_trait]
impl HealthCheckable for EtcdHealthChecker {
    fn name(&self) -> &str {
        "cluster_etcd"
    }

    async fn check(&self) -> HealthCheckResult {
        let status = self.reporter.backend_status();
        if status.healthy {
            return HealthCheckResult::healthy();
        }

        // The error code goes in the reason string because `HealthCheckResult`
        // carries no code field, and an operator scraping /health needs something
        // greppable that ties back to the error-code table.
        HealthCheckResult::unhealthy(format!(
            "{}: discovery mirror is stale, last sync at {} (unix ms)",
            ErrorCode::ClusterEtcdUnreachable.as_str(),
            status.last_sync_unix_ms.unwrap_or(0)
        ))
    }
}

/// Health checker for [`MessageBus`] backends.
pub struct MessageBusHealthChecker {
    name: String,
    bus: Arc<dyn MessageBus>,
}

impl MessageBusHealthChecker {
    pub fn new(name: impl Into<String>, bus: Arc<dyn MessageBus>) -> Self {
        Self {
            name: name.into(),
            bus,
        }
    }
}

#[async_trait]
impl HealthCheckable for MessageBusHealthChecker {
    fn name(&self) -> &str {
        &self.name
    }

    async fn check(&self) -> HealthCheckResult {
        match self.bus.health_check().await {
            Ok(true) => HealthCheckResult::healthy(),
            Ok(false) => HealthCheckResult::unhealthy("health check returned false"),
            Err(e) => HealthCheckResult::unhealthy(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::cluster::ClusterBackendStatus;

    struct StubReporter {
        stale: bool,
    }

    impl ClusterBackendReporter for StubReporter {
        fn backend_status(&self) -> ClusterBackendStatus {
            ClusterBackendStatus {
                backend: "etcd".to_string(),
                healthy: !self.stale,
                stale: self.stale,
                endpoints: Some(vec!["http://127.0.0.1:2379".to_string()]),
                namespace: Some("/rinfra".to_string()),
                lease_ttl_secs: Some(15),
                last_sync_unix_ms: Some(42),
            }
        }
    }

    fn checker(stale: bool) -> EtcdHealthChecker {
        EtcdHealthChecker::new(Arc::new(StubReporter { stale }))
    }

    #[test]
    fn test_etcd_health_checker_name_is_cluster_etcd() {
        // The name is part of the /health response contract.
        assert_eq!(checker(false).name(), "cluster_etcd");
    }

    #[tokio::test]
    async fn test_etcd_health_checker_fresh_mirror_returns_healthy() {
        let result = checker(false).check().await;

        assert!(result.is_healthy());
        assert!(result.error.is_none());
    }

    #[tokio::test]
    async fn test_etcd_health_checker_stale_mirror_returns_unreachable_code() {
        let result = checker(true).check().await;

        assert!(!result.is_healthy());
        let error = result.error.expect("an unhealthy result must explain itself");
        assert!(
            error.contains("CLUSTER_ETCD_UNREACHABLE"),
            "the reason must carry the error code, got: {error}"
        );
        assert!(
            error.contains("42"),
            "the reason must carry the last sync time, got: {error}"
        );
    }
}
