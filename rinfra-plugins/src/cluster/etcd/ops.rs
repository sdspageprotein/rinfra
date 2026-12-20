//! Minimal etcd operation surface used by the etcd discovery backend.
//!
//! The registry logic (keyspace layout, mirror cache, lease timing, backoff and
//! degradation) talks to etcd exclusively through [`EtcdOps`]. That indirection
//! exists so those behaviours stay unit-testable against an in-memory fake:
//! without it, the paths most worth testing — lease expiry, watch reconnection,
//! corrupt values, staleness toggling — would all require a live etcd server and
//! precisely timed failures.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use etcd_client::{
    Certificate, Client, Compare, CompareOp, ConnectOptions, EventType, GetOptions, Identity,
    PutOptions, TlsOptions, Txn, TxnOp, WatchOptions,
};
use futures_util::Stream;
use rinfra_core::cluster::NodeStatus;
use rinfra_core::config::{EtcdClusterConfig, EtcdTlsConfig};
use rinfra_core::error::{AppError, ErrorCode};
use tracing::{debug, info};

/// One key-value pair together with the lease that owns it.
///
/// The lease id travels with the value because an update must be written back
/// under the *same* lease: a plain `Put` would reset the lease to none and turn a
/// node's entry into a permanent key that outlives the process forever.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EtcdEntry {
    pub key: String,
    pub value: String,
    /// 0 means the key has no lease attached.
    pub lease_id: i64,
}

/// Result of a full-range read.
///
/// `revision` is carried alongside the entries so a watch can resume from
/// exactly where the snapshot ended; without it, a resync would either replay
/// events already applied or silently skip events that landed in between.
#[derive(Debug, Clone, Default)]
pub(crate) struct PrefixSnapshot {
    pub revision: i64,
    pub entries: Vec<EtcdEntry>,
}

/// A single change under a watched prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EtcdEvent {
    Put { key: String, value: String },
    Delete { key: String },
}

/// Batches of prefix changes, in store order.
///
/// Batched rather than one event per item because etcd delivers all events of a
/// single revision together, and the mirror should apply them as one unit.
pub(crate) type EtcdEventStream =
    Pin<Box<dyn Stream<Item = Result<Vec<EtcdEvent>, AppError>> + Send>>;

/// Connection facts repeated in every error message and log line.
///
/// Credentials are deliberately absent from this struct: its fields are copied
/// verbatim into error messages, and a struct that cannot hold a password cannot
/// leak one.
#[derive(Debug, Clone)]
pub(crate) struct EtcdTarget {
    pub endpoints: Vec<String>,
    pub connect_timeout_secs: u64,
}

impl EtcdTarget {
    pub(crate) fn from_config(config: &EtcdClusterConfig) -> Self {
        Self {
            endpoints: config.endpoints.clone(),
            connect_timeout_secs: config.connect_timeout_secs,
        }
    }

    /// Comma-joined endpoint list for messages.
    pub(crate) fn endpoints_display(&self) -> String {
        self.endpoints.join(",")
    }
}

/// Registration may replace an existing key. Automatic recovery never may.
#[derive(Clone, Copy)]
pub(crate) enum NodeGuard<'a> {
    Replace,
    Absent,
    Current(&'a EtcdEntry),
}

/// Every node write must either honor the observed operator intent or
/// atomically update that intent together with the leased entry.
#[derive(Clone, Copy)]
pub(crate) enum DesiredStatus<'a> {
    Observed(&'a str, Option<&'a str>),
    Set(&'a str, NodeStatus),
}

/// Operations the etcd registry needs from etcd.
#[async_trait]
pub(crate) trait EtcdOps: Send + Sync + 'static {
    /// Grants a lease and returns its id.
    async fn grant_lease(&self, ttl_secs: i64) -> Result<i64, AppError>;

    /// Performs one keep-alive round trip.
    ///
    /// Returns `CLUSTER_ETCD_LEASE_EXPIRED` when the lease no longer exists, so
    /// the caller can re-grant and re-register instead of believing itself
    /// registered.
    async fn keep_alive(&self, lease_id: i64) -> Result<(), AppError>;

    async fn revoke(&self, lease_id: i64) -> Result<(), AppError>;

    async fn write_node(
        &self,
        key: &str,
        value: &str,
        lease_id: i64,
        guard: NodeGuard<'_>,
        desired: DesiredStatus<'_>,
    ) -> Result<bool, AppError>;

    async fn delete(&self, key: &str) -> Result<(), AppError>;

    /// Reads a single key, including the lease that owns it.
    async fn get(&self, key: &str) -> Result<Option<EtcdEntry>, AppError>;

    /// Reads every key under `prefix` together with the store revision.
    async fn get_prefix(&self, prefix: &str) -> Result<PrefixSnapshot, AppError>;

    /// Streams changes under `prefix` starting at `start_revision` (inclusive).
    async fn watch_prefix(
        &self,
        prefix: &str,
        start_revision: i64,
    ) -> Result<EtcdEventStream, AppError>;
}

/// Credentials plus the bookkeeping needed to refresh an etcd auth token.
///
/// etcd hands out auth tokens from memory and `etcd_client` caches the one it
/// received at connect time for the lifetime of the client. A server restart
/// therefore invalidates that token while the client keeps presenting it, and
/// every request fails with `invalid auth token` until something
/// re-authenticates. `generation` counts successful refreshes so that a burst of
/// concurrent requests failing on the same stale token triggers one
/// `Authenticate` round trip instead of one per request.
struct EtcdAuth {
    username: String,
    password: String,
    generation: AtomicU64,
    refresh: tokio::sync::Mutex<()>,
}

/// Thin wrapper over [`etcd_client::Client`].
///
/// Holds no state beyond the client, the target description and the credentials
/// needed to re-authenticate: every method clones the client, which is cheap
/// because the client is a handle over a shared channel.
pub(crate) struct EtcdClientOps {
    client: Client,
    target: EtcdTarget,
    /// `None` when etcd RBAC is not configured, in which case no token exists to
    /// go stale. Never logged and never rendered into an error message.
    auth: Option<EtcdAuth>,
}

impl EtcdClientOps {
    /// Connects to etcd, honouring the configured timeout, credentials and TLS
    /// options.
    ///
    /// An empty `endpoints` list fails here rather than later: the etcd client
    /// would otherwise accept the empty list and only fail on first use, turning
    /// a configuration mistake into a runtime mystery.
    pub(crate) async fn connect(config: &EtcdClusterConfig) -> Result<Self, AppError> {
        let target = EtcdTarget::from_config(config);
        if target.endpoints.is_empty() {
            return Err(AppError::new(
                ErrorCode::ClusterEtcdUnreachable,
                "plugins.cluster.etcd.endpoints must not be empty when backend = etcd",
            ));
        }

        let mut options = ConnectOptions::new()
            .with_connect_timeout(Duration::from_secs(config.connect_timeout_secs))
            .with_timeout(Duration::from_secs(config.connect_timeout_secs));
        if !config.username.is_empty() {
            options = options.with_user(config.username.clone(), config.password.clone());
        }
        if config.tls.enabled {
            options = options.with_tls(build_tls_options(&config.tls)?);
        }

        // Credentials are reduced to booleans: this line must remain safe to
        // paste into a bug report.
        debug!(
            endpoints = %target.endpoints_display(),
            connect_timeout_secs = config.connect_timeout_secs,
            tls_enabled = config.tls.enabled,
            auth_configured = !config.username.is_empty(),
            "connecting to etcd"
        );

        let client = tokio::time::timeout(
            Duration::from_secs(config.connect_timeout_secs),
            Client::connect(&target.endpoints, Some(options)),
        )
        .await
        .map_err(|_| unreachable_error(&target, "connect timed out"))?
        .map_err(|e| map_etcd_error(&e, &target, None))?;

        let auth = (!config.username.is_empty()).then(|| EtcdAuth {
            username: config.username.clone(),
            password: config.password.clone(),
            generation: AtomicU64::new(0),
            refresh: tokio::sync::Mutex::new(()),
        });

        Ok(Self {
            client,
            target,
            auth,
        })
    }

    /// Runs one etcd request, re-authenticating once if the server rejects the
    /// cached auth token.
    ///
    /// The retry exists because an etcd restart is otherwise unrecoverable for a
    /// cluster using etcd RBAC: the node keeps presenting a token the new server
    /// never issued, every read and write fails, and the discovery mirror stays
    /// stale for as long as the process lives.
    async fn call<T, F, Fut>(&self, lease_id: Option<i64>, request: F) -> Result<T, AppError>
    where
        F: Fn(Client) -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, etcd_client::Error>> + Send,
        T: Send,
    {
        let auth = match &self.auth {
            Some(auth) => auth,
            // Without credentials there is no token, so a failure here is a real
            // failure and retrying would only double the latency.
            None => {
                return request(self.client.clone())
                    .await
                    .map_err(|e| map_etcd_error(&e, &self.target, lease_id));
            }
        };

        let generation = auth.generation.load(Ordering::Acquire);
        let error = match request(self.client.clone()).await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !is_invalid_auth_token(&error.to_string()) {
            return Err(map_etcd_error(&error, &self.target, lease_id));
        }

        self.refresh_auth_token(auth, generation).await?;
        request(self.client.clone())
            .await
            .map_err(|e| map_etcd_error(&e, &self.target, lease_id))
    }

    /// Obtains a fresh auth token, unless a concurrent caller already did.
    ///
    /// The refreshed token lands in the shared slot every sub-client of this
    /// `Client` reads from, so a single `Authenticate` call repairs reads,
    /// writes, leases and watches at once.
    async fn refresh_auth_token(
        &self,
        auth: &EtcdAuth,
        seen_generation: u64,
    ) -> Result<(), AppError> {
        let _guard = auth.refresh.lock().await;
        if auth.generation.load(Ordering::Acquire) != seen_generation {
            // Someone else refreshed while this task waited for the lock; the
            // caller's retry will use that token.
            return Ok(());
        }

        let mut auth_client = self.client.auth_client();
        tokio::time::timeout(
            Duration::from_secs(self.target.connect_timeout_secs),
            auth_client.set_client_auth(auth.username.clone(), auth.password.clone()),
        )
        .await
        .map_err(|_| unreachable_error(&self.target, "re-authentication timed out"))?
        .map_err(|e| map_etcd_error(&e, &self.target, None))?;

        auth.generation.fetch_add(1, Ordering::Release);
        info!(
            endpoints = %self.target.endpoints_display(),
            "re-authenticated with etcd after the server rejected the cached auth token"
        );
        Ok(())
    }
}

#[async_trait]
impl EtcdOps for EtcdClientOps {
    async fn grant_lease(&self, ttl_secs: i64) -> Result<i64, AppError> {
        let resp = self
            .call(None, move |mut client| async move {
                client.lease_grant(ttl_secs, None).await
            })
            .await?;
        Ok(resp.id())
    }

    async fn keep_alive(&self, lease_id: i64) -> Result<(), AppError> {
        // `lease_keep_alive` performs one round trip during setup and already
        // reports a TTL of 0 as "lease not found", so the returned keeper and
        // stream are dropped immediately: the caller drives the interval itself
        // and a long-lived stream would hide expiry behind a silent channel.
        self.call(Some(lease_id), move |mut client| async move {
            client.lease_keep_alive(lease_id).await.map(|_| ())
        })
        .await
    }

    async fn revoke(&self, lease_id: i64) -> Result<(), AppError> {
        self.call(Some(lease_id), move |mut client| async move {
            client.lease_revoke(lease_id).await.map(|_| ())
        })
        .await
    }

    async fn write_node(
        &self,
        key: &str,
        value: &str,
        lease_id: i64,
        guard: NodeGuard<'_>,
        desired: DesiredStatus<'_>,
    ) -> Result<bool, AppError> {
        let mut conditions = match guard {
            NodeGuard::Replace => Vec::new(),
            NodeGuard::Absent => vec![Compare::version(key, CompareOp::Equal, 0)],
            NodeGuard::Current(entry) => vec![
                Compare::lease(key, CompareOp::Equal, entry.lease_id),
                Compare::value(key, CompareOp::Equal, entry.value.as_str()),
            ],
        };
        let mut writes = vec![TxnOp::put(
            key,
            value,
            Some(PutOptions::new().with_lease(lease_id)),
        )];
        match desired {
            DesiredStatus::Observed(path, None) => {
                conditions.push(Compare::version(path, CompareOp::Equal, 0));
            }
            DesiredStatus::Observed(path, Some(status)) => {
                conditions.push(Compare::value(path, CompareOp::Equal, status));
            }
            DesiredStatus::Set(path, NodeStatus::Online) => {
                writes.push(TxnOp::delete(path, None));
            }
            DesiredStatus::Set(path, status) => {
                writes.push(TxnOp::put(path, status.as_str(), None));
            }
        }
        let txn = Txn::new().when(conditions).and_then(writes);
        self.call(Some(lease_id), move |mut client| {
            let txn = txn.clone();
            async move { client.txn(txn).await.map(|resp| resp.succeeded()) }
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<(), AppError> {
        let key = key.to_string();
        self.call(None, move |mut client| {
            let key = key.clone();
            async move { client.delete(key, None).await.map(|_| ()) }
        })
        .await
    }

    async fn get(&self, key: &str) -> Result<Option<EtcdEntry>, AppError> {
        let key = key.to_string();
        let resp = self
            .call(None, move |mut client| {
                let key = key.clone();
                async move { client.get(key, None).await }
            })
            .await?;
        Ok(resp.kvs().first().and_then(read_entry))
    }

    async fn get_prefix(&self, prefix: &str) -> Result<PrefixSnapshot, AppError> {
        let prefix = prefix.to_string();
        let resp = self
            .call(None, move |mut client| {
                let prefix = prefix.clone();
                async move { client.get(prefix, Some(GetOptions::new().with_prefix())).await }
            })
            .await?;

        let revision = resp.header().map(|h| h.revision()).unwrap_or(0);
        let mut entries = Vec::with_capacity(resp.kvs().len());
        for kv in resp.kvs() {
            match read_entry(kv) {
                Some(entry) => entries.push(entry),
                // A non-UTF-8 key or value cannot be a node entry this build
                // wrote. Skipping keeps one foreign key from failing the whole
                // sync, which would leave the mirror empty and the node unable
                // to discover anything.
                None => debug!("skipping non-utf8 etcd entry during prefix read"),
            }
        }

        Ok(PrefixSnapshot { revision, entries })
    }

    async fn watch_prefix(
        &self,
        prefix: &str,
        start_revision: i64,
    ) -> Result<EtcdEventStream, AppError> {
        let prefix = prefix.to_string();
        let mut options = WatchOptions::new().with_prefix();
        if start_revision > 0 {
            options = options.with_start_revision(start_revision);
        }

        let (watcher, stream) = self
            .call(None, move |mut client| {
                let prefix = prefix.clone();
                let options = options.clone();
                async move { client.watch(prefix, Some(options)).await }
            })
            .await?;

        let target = self.target.clone();
        // The watcher handle rides along in the unfold state: dropping it
        // cancels the server-side watch, so it must outlive the stream.
        let events = futures_util::stream::unfold(
            Some((watcher, stream, target)),
            |state| async move {
                let (watcher, mut stream, target) = state?;
                match stream.message().await {
                    Ok(Some(resp)) => {
                        if resp.canceled() {
                            let reason = resp.cancel_reason().to_string();
                            return Some((
                                Err(unreachable_error(
                                    &target,
                                    format!("watch canceled by server: {reason}"),
                                )),
                                None,
                            ));
                        }
                        let batch = resp.events().iter().filter_map(convert_event).collect();
                        Some((Ok(batch), Some((watcher, stream, target))))
                    }
                    // A clean end-of-stream still means the caller lost its
                    // change feed, so it is surfaced as an error rather than as
                    // a normal completion the caller might ignore.
                    Ok(None) => Some((
                        Err(unreachable_error(&target, "watch stream closed by server")),
                        None,
                    )),
                    Err(e) => Some((Err(map_etcd_error(&e, &target, None)), None)),
                }
            },
        );

        Ok(Box::pin(events))
    }
}

/// Converts one etcd key-value pair, dropping non-UTF-8 keys or values.
fn read_entry(kv: &etcd_client::KeyValue) -> Option<EtcdEntry> {
    Some(EtcdEntry {
        key: kv.key_str().ok()?.to_string(),
        value: kv.value_str().ok()?.to_string(),
        lease_id: kv.lease(),
    })
}

/// Converts one etcd event, dropping entries whose key or value is not UTF-8.
fn convert_event(event: &etcd_client::Event) -> Option<EtcdEvent> {
    let kv = event.kv()?;
    let key = kv.key_str().ok()?.to_string();
    match event.event_type() {
        EventType::Put => Some(EtcdEvent::Put {
            key,
            value: kv.value_str().ok()?.to_string(),
        }),
        EventType::Delete => Some(EtcdEvent::Delete { key }),
    }
}

/// Assembles TLS options from PEM files on disk.
fn build_tls_options(tls: &EtcdTlsConfig) -> Result<TlsOptions, AppError> {
    let mut options = TlsOptions::new();
    if !tls.ca_cert_path.is_empty() {
        let pem = read_pem(&tls.ca_cert_path, "ca_cert_path")?;
        options = options.ca_certificate(Certificate::from_pem(pem));
    }
    if !tls.client_cert_path.is_empty() || !tls.client_key_path.is_empty() {
        // A half-configured identity would make the handshake fail with an
        // opaque TLS error, so it is rejected here with the missing field named.
        if tls.client_cert_path.is_empty() || tls.client_key_path.is_empty() {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "plugins.cluster.etcd.tls requires both client_cert_path and client_key_path",
            ));
        }
        let cert = read_pem(&tls.client_cert_path, "client_cert_path")?;
        let key = read_pem(&tls.client_key_path, "client_key_path")?;
        options = options.identity(Identity::from_pem(cert, key));
    }
    if !tls.domain_name.is_empty() {
        options = options.domain_name(tls.domain_name.clone());
    }
    Ok(options)
}

fn read_pem(path: &str, field: &str) -> Result<Vec<u8>, AppError> {
    std::fs::read(path).map_err(|e| {
        AppError::with_source(
            ErrorCode::ConfigValidationFailed,
            format!("cannot read plugins.cluster.etcd.tls.{field} at {path}"),
            e,
        )
    })
}

/// Builds a `CLUSTER_ETCD_UNREACHABLE` error carrying the endpoints and timeout.
///
/// Every unreachable error goes through here so the operator always learns which
/// endpoints were tried and how long the client waited.
pub(crate) fn unreachable_error(target: &EtcdTarget, detail: impl AsRef<str>) -> AppError {
    AppError::new(
        ErrorCode::ClusterEtcdUnreachable,
        format!(
            "etcd unreachable at [{}] within {}s: {}",
            target.endpoints_display(),
            target.connect_timeout_secs,
            detail.as_ref()
        ),
    )
}

fn map_etcd_error(
    err: &etcd_client::Error,
    target: &EtcdTarget,
    lease_id: Option<i64>,
) -> AppError {
    classify_etcd_error(&err.to_string(), target, lease_id)
}

/// Maps a rendered etcd error message onto a project error code.
///
/// Classification works off the message text rather than the `etcd_client::Error`
/// variants because etcd reports a vanished lease as an ordinary gRPC status;
/// the variant alone cannot tell an expired lease apart from any other
/// server-side rejection.
pub(crate) fn classify_etcd_error(
    detail: &str,
    target: &EtcdTarget,
    lease_id: Option<i64>,
) -> AppError {
    if is_lease_not_found(detail) {
        let lease = lease_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        return AppError::new(
            ErrorCode::ClusterEtcdLeaseExpired,
            format!("etcd lease {lease} no longer exists: {detail}"),
        );
    }
    unreachable_error(target, detail)
}

/// etcd phrases a missing lease differently depending on which RPC noticed it,
/// so all known spellings are matched.
fn is_lease_not_found(detail: &str) -> bool {
    let lower = detail.to_ascii_lowercase();
    lower.contains("lease not found")
        || lower.contains("requested lease not found")
        || lower.contains("lease does not exist")
        || lower.contains("ttl is not found")
}

/// True when etcd rejected the auth token this client is presenting.
///
/// Matched on the message because etcd reports it as a plain `Unauthenticated`
/// status, which is also what a wrong password produces; the text is what tells
/// "your token is stale, ask for a new one" apart from "your credentials are
/// wrong, retrying will not help".
pub(crate) fn is_invalid_auth_token(detail: &str) -> bool {
    let lower = detail.to_ascii_lowercase();
    lower.contains("invalid auth token") || lower.contains("auth token is not provided")
}

#[cfg(test)]
pub(crate) use fake::FakeEtcdOps;

#[cfg(test)]
mod fake {
    use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
    use std::sync::Mutex;

    use super::*;

    /// Signal carried on the fake's broadcast channel.
    ///
    /// A deliberate `Break` variant lets a test interrupt a watch stream at an
    /// exact moment, which is what makes the reconnect-and-resync path testable
    /// at all.
    #[derive(Debug, Clone)]
    enum WatchSignal {
        Events(Vec<EtcdEvent>),
        Break,
    }

    #[derive(Default)]
    struct FakeState {
        revision: i64,
        /// key -> (value, lease_id)
        entries: BTreeMap<String, (String, i64)>,
        live_leases: HashSet<i64>,
        next_lease_id: i64,
        /// Failures injected by tests, consumed one per matching call.
        failures: VecDeque<(&'static str, ErrorCode, String)>,
        /// Per-operation call counters, keyed by method name.
        calls: HashMap<&'static str, usize>,
    }

    /// In-memory [`EtcdOps`] with failure injection.
    pub(crate) struct FakeEtcdOps {
        state: Mutex<FakeState>,
        watch_tx: tokio::sync::broadcast::Sender<WatchSignal>,
        target: EtcdTarget,
    }

    impl FakeEtcdOps {
        pub(crate) fn new() -> Self {
            let (watch_tx, _) = tokio::sync::broadcast::channel(256);
            Self {
                state: Mutex::new(FakeState {
                    next_lease_id: 100,
                    ..FakeState::default()
                }),
                watch_tx,
                target: EtcdTarget {
                    endpoints: vec!["http://127.0.0.1:2379".to_string()],
                    connect_timeout_secs: 5,
                },
            }
        }

        /// Makes the next call to `op` fail with `code`.
        pub(crate) fn fail_next(&self, op: &'static str, code: ErrorCode, message: &str) {
            self.state
                .lock()
                .unwrap()
                .failures
                .push_back((op, code, message.to_string()));
        }

        /// Writes a value without touching leases, so tests can plant a corrupt
        /// entry that no encoder would ever produce.
        pub(crate) fn set_raw(&self, key: &str, value: &str) {
            let mut state = self.state.lock().unwrap();
            state.revision += 1;
            state.entries.insert(key.to_string(), (value.to_string(), 0));
            drop(state);
            let _ = self.watch_tx.send(WatchSignal::Events(vec![EtcdEvent::Put {
                key: key.to_string(),
                value: value.to_string(),
            }]));
        }

        /// Removes a key as if its lease had expired, emitting a delete event.
        pub(crate) fn expire_lease(&self, lease_id: i64) {
            let removed: Vec<String> = {
                let mut state = self.state.lock().unwrap();
                state.live_leases.remove(&lease_id);
                let keys: Vec<String> = state
                    .entries
                    .iter()
                    .filter(|(_, (_, id))| *id == lease_id)
                    .map(|(k, _)| k.clone())
                    .collect();
                for key in &keys {
                    state.entries.remove(key);
                }
                if !keys.is_empty() {
                    state.revision += 1;
                }
                keys
            };
            if !removed.is_empty() {
                let events = removed
                    .into_iter()
                    .map(|key| EtcdEvent::Delete { key })
                    .collect();
                let _ = self.watch_tx.send(WatchSignal::Events(events));
            }
        }

        /// Interrupts every live watch stream.
        pub(crate) fn break_watch(&self) {
            let _ = self.watch_tx.send(WatchSignal::Break);
        }

        pub(crate) fn call_count(&self, op: &'static str) -> usize {
            self.state
                .lock()
                .unwrap()
                .calls
                .get(op)
                .copied()
                .unwrap_or(0)
        }

        pub(crate) fn lease_is_live(&self, lease_id: i64) -> bool {
            self.state.lock().unwrap().live_leases.contains(&lease_id)
        }

        pub(crate) fn contains_key(&self, key: &str) -> bool {
            self.state.lock().unwrap().entries.contains_key(key)
        }

        pub(crate) fn lease_of(&self, key: &str) -> Option<i64> {
            self.state
                .lock()
                .unwrap()
                .entries
                .get(key)
                .map(|(_, id)| *id)
        }

        pub(crate) fn value_of(&self, key: &str) -> Option<String> {
            self.state
                .lock()
                .unwrap()
                .entries
                .get(key)
                .map(|(v, _)| v.clone())
        }

        // Test fixture for entries written by a separate registry.
        pub(crate) async fn put_with_lease(
            &self,
            key: &str,
            value: &str,
            lease_id: i64,
        ) -> Result<(), AppError> {
            self.write_node(
                key,
                value,
                lease_id,
                NodeGuard::Replace,
                DesiredStatus::Observed("/test/unused", None),
            )
            .await
            .map(|_| ())
        }

        /// Records the call and returns the injected failure, if any.
        fn enter(&self, op: &'static str) -> Result<(), AppError> {
            let mut state = self.state.lock().unwrap();
            *state.calls.entry(op).or_insert(0) += 1;
            let position = state.failures.iter().position(|(target, _, _)| *target == op);
            match position {
                Some(index) => {
                    let (_, code, message) = state.failures.remove(index).expect("index in range");
                    Err(AppError::new(code, message))
                }
                None => Ok(()),
            }
        }
    }

    #[async_trait]
    impl EtcdOps for FakeEtcdOps {
        async fn grant_lease(&self, _ttl_secs: i64) -> Result<i64, AppError> {
            self.enter("grant_lease")?;
            let mut state = self.state.lock().unwrap();
            state.next_lease_id += 1;
            let lease_id = state.next_lease_id;
            state.live_leases.insert(lease_id);
            Ok(lease_id)
        }

        async fn keep_alive(&self, lease_id: i64) -> Result<(), AppError> {
            self.enter("keep_alive")?;
            if self.state.lock().unwrap().live_leases.contains(&lease_id) {
                Ok(())
            } else {
                Err(classify_etcd_error(
                    "requested lease not found",
                    &self.target,
                    Some(lease_id),
                ))
            }
        }

        async fn revoke(&self, lease_id: i64) -> Result<(), AppError> {
            self.enter("revoke")?;
            self.expire_lease(lease_id);
            Ok(())
        }

        async fn write_node(
            &self,
            key: &str,
            value: &str,
            lease_id: i64,
            guard: NodeGuard<'_>,
            desired: DesiredStatus<'_>,
        ) -> Result<bool, AppError> {
            self.enter("write_node")?;
            {
                let mut state = self.state.lock().unwrap();
                let current = state.entries.get(key);
                let matches = match guard {
                    NodeGuard::Replace => true,
                    NodeGuard::Absent => current.is_none(),
                    NodeGuard::Current(entry) => {
                        current.is_some_and(|(v, id)| v == &entry.value && *id == entry.lease_id)
                    }
                };
                if !matches {
                    return Ok(false);
                }
                if !state.live_leases.contains(&lease_id) {
                    return Err(classify_etcd_error(
                        "requested lease not found",
                        &self.target,
                        Some(lease_id),
                    ));
                }
                match desired {
                    DesiredStatus::Observed(path, expected) => {
                        if state.entries.get(path).map(|(v, _)| v.as_str()) != expected {
                            return Ok(false);
                        }
                    }
                    DesiredStatus::Set(path, NodeStatus::Online) => {
                        state.entries.remove(path);
                    }
                    DesiredStatus::Set(path, status) => {
                        state
                            .entries
                            .insert(path.to_owned(), (status.as_str().to_owned(), 0));
                    }
                }
                state.revision += 1;
                state
                    .entries
                    .insert(key.to_owned(), (value.to_owned(), lease_id));
            }
            let _ = self.watch_tx.send(WatchSignal::Events(vec![EtcdEvent::Put {
                key: key.to_owned(),
                value: value.to_owned(),
            }]));
            Ok(true)
        }

        async fn delete(&self, key: &str) -> Result<(), AppError> {
            self.enter("delete")?;
            let existed = {
                let mut state = self.state.lock().unwrap();
                let existed = state.entries.remove(key).is_some();
                if existed {
                    state.revision += 1;
                }
                existed
            };
            if existed {
                let _ = self
                    .watch_tx
                    .send(WatchSignal::Events(vec![EtcdEvent::Delete {
                        key: key.to_string(),
                    }]));
            }
            Ok(())
        }

        async fn get(&self, key: &str) -> Result<Option<EtcdEntry>, AppError> {
            self.enter("get")?;
            let state = self.state.lock().unwrap();
            Ok(state.entries.get(key).map(|(value, lease_id)| EtcdEntry {
                key: key.to_string(),
                value: value.clone(),
                lease_id: *lease_id,
            }))
        }

        async fn get_prefix(&self, prefix: &str) -> Result<PrefixSnapshot, AppError> {
            self.enter("get_prefix")?;
            let state = self.state.lock().unwrap();
            Ok(PrefixSnapshot {
                revision: state.revision,
                entries: state
                    .entries
                    .iter()
                    .filter(|(key, _)| key.starts_with(prefix))
                    .map(|(key, (value, lease_id))| EtcdEntry {
                        key: key.clone(),
                        value: value.clone(),
                        lease_id: *lease_id,
                    })
                    .collect(),
            })
        }

        async fn watch_prefix(
            &self,
            prefix: &str,
            _start_revision: i64,
        ) -> Result<EtcdEventStream, AppError> {
            self.enter("watch_prefix")?;
            let prefix = prefix.to_string();
            let target = self.target.clone();
            let receiver = self.watch_tx.subscribe();

            let stream = futures_util::stream::unfold(
                Some((receiver, prefix, target)),
                |state| async move {
                    let (mut receiver, prefix, target) = state?;
                    loop {
                        match receiver.recv().await {
                            Ok(WatchSignal::Events(events)) => {
                                let batch: Vec<EtcdEvent> = events
                                    .into_iter()
                                    .filter(|e| event_key(e).starts_with(&prefix))
                                    .collect();
                                if batch.is_empty() {
                                    continue;
                                }
                                return Some((Ok(batch), Some((receiver, prefix, target))));
                            }
                            Ok(WatchSignal::Break) => {
                                return Some((
                                    Err(unreachable_error(&target, "injected watch break")),
                                    None,
                                ));
                            }
                            Err(_) => return None,
                        }
                    }
                },
            );

            Ok(Box::pin(stream))
        }
    }

    fn event_key(event: &EtcdEvent) -> &str {
        match event {
            EtcdEvent::Put { key, .. } => key,
            EtcdEvent::Delete { key } => key,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> EtcdTarget {
        EtcdTarget {
            endpoints: vec!["http://10.0.0.1:2379".to_string()],
            connect_timeout_secs: 7,
        }
    }

    #[tokio::test]
    async fn test_etcd_client_ops_build_with_empty_endpoints_returns_unreachable() {
        let config = EtcdClusterConfig::default();
        assert!(config.endpoints.is_empty(), "default has no endpoints");

        let err = EtcdClientOps::connect(&config)
            .await
            .err()
            .expect("empty endpoints must be rejected");
        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
        assert!(err.message.contains("endpoints must not be empty"));
    }

    #[test]
    fn test_map_lease_not_found_returns_lease_expired_code() {
        let err = classify_etcd_error(
            "grpc request error: etcdserver: requested lease not found",
            &target(),
            Some(7788),
        );
        assert_eq!(err.code, ErrorCode::ClusterEtcdLeaseExpired);
        assert!(err.message.contains("7788"), "message must carry lease id");
    }

    #[test]
    fn test_classify_etcd_error_transport_returns_unreachable_with_endpoints_and_timeout() {
        let err = classify_etcd_error("transport error: connection refused", &target(), None);
        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
        assert!(err.message.contains("http://10.0.0.1:2379"));
        assert!(err.message.contains("7s"));
    }

    #[test]
    fn test_is_invalid_auth_token_etcd_restart_message_returns_true() {
        // Verbatim status text observed after restarting an etcd with RBAC on.
        assert!(is_invalid_auth_token(
            "grpc request error: status: Unauthenticated, message: \"etcdserver: invalid auth token\""
        ));
    }

    #[test]
    fn test_is_invalid_auth_token_missing_token_message_returns_true() {
        assert!(is_invalid_auth_token(
            "grpc request error: etcdserver: auth token is not provided"
        ));
    }

    #[test]
    fn test_is_invalid_auth_token_wrong_password_returns_false() {
        // Re-authenticating cannot fix bad credentials, so this must not retry.
        assert!(!is_invalid_auth_token(
            "grpc request error: etcdserver: authentication failed, invalid user ID or password"
        ));
    }

    #[test]
    fn test_is_invalid_auth_token_transport_error_returns_false() {
        assert!(!is_invalid_auth_token("transport error: connection refused"));
    }

    #[test]
    fn test_classify_etcd_error_invalid_auth_token_returns_unreachable() {
        // A token rejection that survives the retry is still an etcd the node
        // cannot use, so it degrades through the same code as any other outage.
        let err = classify_etcd_error("etcdserver: invalid auth token", &target(), None);
        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
    }

    #[tokio::test]
    async fn test_fake_etcd_ops_put_then_get_prefix_returns_entry() {
        let ops = FakeEtcdOps::new();
        let lease = ops.grant_lease(15).await.unwrap();
        ops.put_with_lease("/rinfra/nodes/n1", "{}", lease)
            .await
            .unwrap();

        let snapshot = ops.get_prefix("/rinfra/nodes/").await.unwrap();
        assert_eq!(snapshot.entries.len(), 1);
        assert_eq!(snapshot.entries[0].key, "/rinfra/nodes/n1");
        assert_eq!(snapshot.entries[0].lease_id, lease);
        assert!(snapshot.revision > 0);
    }

    #[tokio::test]
    async fn test_fake_etcd_ops_keep_alive_after_expiry_returns_lease_expired() {
        let ops = FakeEtcdOps::new();
        let lease = ops.grant_lease(15).await.unwrap();
        ops.keep_alive(lease).await.unwrap();

        ops.expire_lease(lease);

        let err = ops.keep_alive(lease).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterEtcdLeaseExpired);
    }

    #[tokio::test]
    async fn test_fake_etcd_ops_fail_next_applies_once() {
        let ops = FakeEtcdOps::new();
        ops.fail_next("grant_lease", ErrorCode::ClusterEtcdUnreachable, "boom");

        let err = ops.grant_lease(15).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ClusterEtcdUnreachable);
        // The injected failure is consumed, so the retry succeeds.
        assert!(ops.grant_lease(15).await.is_ok());
        assert_eq!(ops.call_count("grant_lease"), 2);
    }

    #[tokio::test]
    async fn test_fake_etcd_ops_revoke_removes_leased_entries() {
        let ops = FakeEtcdOps::new();
        let lease = ops.grant_lease(15).await.unwrap();
        ops.put_with_lease("/rinfra/nodes/n1", "{}", lease)
            .await
            .unwrap();

        ops.revoke(lease).await.unwrap();

        assert!(!ops.contains_key("/rinfra/nodes/n1"));
        assert!(!ops.lease_is_live(lease));
    }
}