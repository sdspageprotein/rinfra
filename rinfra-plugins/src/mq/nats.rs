use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_nats::jetstream;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::StreamExt;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use rinfra_core::config::NatsConfig;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::mq::{Message, MessageBus, MessageReceiver, MessageReceiverImpl};

// Keep only the JetStream reply handle. Payload ownership moves to the caller.
// A redelivery refreshes the existing slot, even when the table is full.
struct PendingAcks<T> {
    entries: Mutex<HashMap<String, (Instant, Arc<T>)>>,
    capacity: usize,
    ttl: Duration,
    space: Notify,
}

impl<T> PendingAcks<T> {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            entries: Mutex::default(),
            capacity,
            ttl,
            space: Notify::new(),
        }
    }

    async fn track(&self, id: &str, handle: T) {
        loop {
            let available = self.space.notified();
            {
                let mut entries = self.entries.lock().await;
                if entries.len() < self.capacity || entries.contains_key(id) {
                    entries.insert(id.to_owned(), (Instant::now(), Arc::new(handle)));
                    return;
                }
            }
            available.await;
        }
    }

    async fn expire(&self) {
        let mut entries = self.entries.lock().await;
        let before = entries.len();
        entries.retain(|_, (since, _)| since.elapsed() < self.ttl);
        if entries.len() != before {
            self.space.notify_waiters();
        }
    }

    async fn confirm<F, Fut>(&self, id: &str, send: F) -> Result<(), AppError>
    where
        F: FnOnce(Arc<T>) -> Fut,
        Fut: Future<Output = Result<(), AppError>>,
    {
        let handle = self
            .entries
            .lock()
            .await
            .get(id)
            .filter(|(since, _)| since.elapsed() < self.ttl)
            .map(|(_, handle)| handle.clone())
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::Internal,
                    "unknown or expired JetStream acknowledgement",
                )
            })?;

        // No mutex across network I/O. A timeout or cancellation leaves the
        // handle available for retry. A late success cannot erase a redelivery.
        send(handle.clone()).await?;
        let mut entries = self.entries.lock().await;
        if entries
            .get(id)
            .is_some_and(|(_, current)| Arc::ptr_eq(&handle, current))
        {
            entries.remove(id);
            self.space.notify_waiters();
        }
        Ok(())
    }
}

struct DeliveryAck {
    topic: String,
    subscription: Arc<str>,
    acker: jetstream::message::Acker,
}

type JetStreamAcks = PendingAcks<DeliveryAck>;

// The SDK owns a background pull task until the stream is dropped, even
// when a host keeps an idle receiver after stopping its application.
struct PullStream {
    stream: std::sync::Mutex<Option<jetstream::consumer::pull::Stream>>,
    runtime: tokio::runtime::Handle,
}

impl PullStream {
    fn close(&self) {
        // async-nats spawns an unsubscribe task on drop. Both host shutdown
        // and dropping an individual receiver can run outside Tokio.
        let stream = self.stream.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(stream) = stream {
            let _enter = self.runtime.enter();
            drop(stream);
        }
    }
}

impl Drop for PullStream {
    fn drop(&mut self) {
        self.close();
    }
}

struct NatsReceiver {
    prefix: Arc<str>,
    subscription: Arc<str>,
    scope_by_consumer: bool,
    messages: Arc<PullStream>,
    pending: Arc<JetStreamAcks>,
    shutdown: CancellationToken,
}

#[async_trait]
impl MessageReceiverImpl for NatsReceiver {
    async fn recv(&mut self) -> Option<Message> {
        loop {
            let result = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => return None,
                item = std::future::poll_fn(|cx| {
                    let mut slot = self.messages.stream.lock().unwrap();
                    match slot.as_mut() {
                        Some(stream) => stream.poll_next_unpin(cx),
                        None => std::task::Poll::Ready(None),
                    }
                }) => item?,
            };
            let delivery = match result {
                Ok(message) => message,
                Err(e) => {
                    warn!(error = %e, "nats message receive error");
                    continue;
                }
            };
            let info = match delivery.info() {
                Ok(info) => info,
                Err(e) => {
                    warn!(error = %e, "missing JetStream metadata");
                    continue;
                }
            };
            // Only WorkQueue streams forbid overlapping consumer filters.
            // A redelivery to the same consumer must still refresh its own slot.
            let id = if self.scope_by_consumer {
                format!("{}:{}/{}", info.stream, info.stream_sequence, info.consumer)
            } else {
                format!("{}:{}", info.stream, info.stream_sequence)
            };
            let created_at = (info.published.unix_timestamp_nanos() / 1_000_000).max(0) as u64;
            let (raw, acker) = delivery.split();
            let Some(topic) = raw.subject.strip_prefix(self.prefix.as_ref()) else {
                warn!("JetStream delivered a subject outside the configured namespace");
                continue;
            };
            if !matches_subscription(&self.subscription, topic) {
                warn!("JetStream consumer filter changed during subscription");
                return None;
            }
            let topic = topic.to_owned();
            let ack = DeliveryAck {
                topic: topic.clone(),
                subscription: self.subscription.clone(),
                acker,
            };
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => return None,
                _ = self.pending.track(&id, ack) => {}
            }
            let mut headers = HashMap::new();
            if let Some(h) = raw.headers.as_ref() {
                for (key, values) in h.iter() {
                    // JetStream stores the publish guard alongside the payload.
                    // Keep it out of the application headers.
                    let key: &str = key.as_ref();
                    if key.eq_ignore_ascii_case(async_nats::header::NATS_EXPECTED_STREAM.as_ref()) {
                        continue;
                    }
                    if let Some(val) = values.iter().next() {
                        headers.insert(key.to_string(), val.to_string());
                    }
                }
            }
            metrics::counter!("mq_messages_consumed_total", "topic" => topic.clone()).increment(1);
            return Some(Message {
                id,
                topic,
                payload: raw.payload.to_vec(),
                headers,
                created_at,
            });
        }
    }
}

fn matches_subscription(filter: &str, topic: &str) -> bool {
    let mut parts = topic.split('.');
    for token in filter.split('.') {
        let Some(part) = parts.next() else {
            return false;
        };
        match token {
            ">" => return true,
            "*" => {}
            _ if token == part => {}
            _ => return false,
        }
    }
    parts.next().is_none()
}

// '~' separates two independently encoded fields. Exclude '-' so new
// durables can never collide with the legacy "group-flattenedTopic" format.
fn durable_name(group: &str, topic: &str) -> String {
    let encode = |s: &str| URL_SAFE_NO_PAD.encode(s).replace('-', "+");
    format!("v2~{}~{}", encode(group), encode(topic))
}

fn has_filter(consumer: &jetstream::consumer::PullConsumer, subject: &str) -> bool {
    let config = &consumer.cached_info().config;
    config.filter_subject == subject && config.filter_subjects.is_empty()
}

// Apply the same contract to legacy and current durables. Only adjust our
// pull requests. Reconfiguring a host consumer can affect other subscribers.
fn consumer_stream<'a>(
    consumer: &'a jetstream::consumer::PullConsumer,
    subject: &str,
) -> Result<jetstream::consumer::pull::StreamBuilder<'a>, AppError> {
    let info = consumer.cached_info();
    let config = &info.config;
    let incompatible = |reason: &str| {
        AppError::new(
            ErrorCode::MqSubscribeFailed,
            format!("JetStream consumer '{}': {reason}", info.name),
        )
    };
    if !has_filter(consumer, subject) {
        return Err(incompatible(&format!("filter does not match {subject}")));
    }
    if config.ack_policy != jetstream::consumer::AckPolicy::Explicit {
        return Err(incompatible("MessageBus requires AckPolicy::Explicit"));
    }
    if config.headers_only {
        return Err(incompatible(
            "MessageBus requires payloads (headers_only=false)",
        ));
    }

    // Keep the async-nats messages() defaults unless the server's limits
    // require less. JetStream permits a heartbeat of at most half the expiry.
    let mut builder = consumer.stream();
    if config.max_batch > 0 {
        builder = builder.max_messages_per_batch(config.max_batch.min(200) as usize);
    }
    if config.max_bytes > 0 {
        let bytes = usize::try_from(config.max_bytes)
            .map_err(|_| incompatible("max_bytes exceeds the platform limit"))?;
        builder = builder.max_bytes_per_batch(bytes);
    }
    let mut expires = Duration::from_secs(30);
    if !config.max_expires.is_zero() {
        expires = expires.min(config.max_expires);
    }
    Ok(builder.expires(expires).heartbeat(expires / 2))
}

fn subject_prefix(config: &NatsConfig) -> Result<String, AppError> {
    let prefix = &config.subject_prefix;
    if prefix.is_empty() && !config.create_stream {
        return Ok(String::new());
    }
    if prefix.split('.').any(|part| {
        part.is_empty()
            || part.contains(['*', '>'])
            || part.chars().any(|c| c.is_whitespace() || c.is_control())
    }) {
        return Err(AppError::new(
            ErrorCode::ConfigValidationFailed,
            "invalid NATS subject_prefix",
        ));
    }
    Ok(format!("{prefix}."))
}

pub struct NatsBus {
    prefix: Arc<str>,
    create_consumer: bool,
    owns_client: bool,
    readers: std::sync::Mutex<Vec<Weak<PullStream>>>,
    client: async_nats::Client,
    jetstream: jetstream::Context,
    stream_name: String,
    consumer_group: String,
    pending: Arc<JetStreamAcks>,
    shutdown: CancellationToken,
}

impl NatsBus {
    pub(crate) fn validate(config: &NatsConfig) -> Result<(), AppError> {
        subject_prefix(config)?;
        if config.max_pending_acks == 0 || config.pending_ack_ttl_secs == 0 {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "plugins.mq.nats.max_pending_acks and pending_ack_ttl_secs must be positive",
            ));
        }
        Ok(())
    }

    pub async fn connect(config: &NatsConfig) -> Result<Self, AppError> {
        Self::validate(config)?;
        let mut opts = async_nats::ConnectOptions::new()
            .connection_timeout(Duration::from_secs(config.connect_timeout_secs))
            .name("rinfra-mq");

        if let Some(max) = config.max_reconnects {
            opts = opts.max_reconnects(max);
        }

        let client = opts
            .connect(&config.url)
            .await
            .map_err(|e| AppError::new(ErrorCode::Internal, format!("nats connect failed: {e}")))?;

        Self::attach(client, config, true).await
    }

    /// Share a host connection. Closing the bus stops its own receivers only.
    pub async fn from_client(
        client: async_nats::Client,
        config: &NatsConfig,
    ) -> Result<Self, AppError> {
        Self::attach(client, config, false).await
    }

    async fn attach(
        client: async_nats::Client,
        config: &NatsConfig,
        owns_client: bool,
    ) -> Result<Self, AppError> {
        Self::validate(config)?;
        let prefix = subject_prefix(config)?;
        let js = jetstream::new(client.clone());
        if config.create_stream {
            js.get_or_create_stream(jetstream::stream::Config {
                name: config.stream_name.clone(),
                subjects: vec![format!("{prefix}>")],
                retention: jetstream::stream::RetentionPolicy::WorkQueue,
                ..Default::default()
            })
            .await
            .map_err(|e| {
                AppError::with_source(
                    ErrorCode::PluginInitFailed,
                    "NATS stream creation failed",
                    e,
                )
            })?;
        } else {
            js.get_stream(&config.stream_name).await.map_err(|e| {
                AppError::with_source(ErrorCode::PluginInitFailed, "NATS stream lookup failed", e)
            })?;
        }

        let ttl = Duration::from_secs(config.pending_ack_ttl_secs);
        let pending = Arc::new(JetStreamAcks::new(config.max_pending_acks, ttl));
        let shutdown = CancellationToken::new();
        let weak = Arc::downgrade(&pending);
        let stop = shutdown.clone();
        tokio::spawn(async move {
            let period = ttl.min(Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep(period) => {
                        let Some(acks) = weak.upgrade() else { break };
                        acks.expire().await;
                    }
                }
            }
        });
        Ok(Self {
            owns_client,
            readers: std::sync::Mutex::default(),
            create_consumer: config.create_consumer,
            prefix: prefix.into(),
            client,
            jetstream: js,
            stream_name: config.stream_name.clone(),
            consumer_group: config.consumer_group.clone(),
            pending,
            shutdown,
        })
    }

    /// Reuse the connection and JetStream context established at startup.
    pub fn client(&self) -> &async_nats::Client {
        &self.client
    }

    pub fn jetstream(&self) -> &jetstream::Context {
        &self.jetstream
    }

    /// Stable stream and sequence for deduplication across JetStream consumers.
    /// Pass the full `message.id` to `MessageBus::ack`.
    pub fn stream_message_id(message: &Message) -> &str {
        // JetStream stream names cannot contain '/'.
        message.id.split_once('/').map_or(&message.id, |(id, _)| id)
    }

    pub(crate) fn stop_readers(&self) {
        self.shutdown.cancel();
        for reader in self.readers.lock().unwrap().drain(..) {
            if let Some(slot) = reader.upgrade() {
                slot.close();
            }
        }
    }

    fn subject(&self, topic: &str) -> String {
        format!("{}{topic}", self.prefix)
    }
}

#[async_trait]
impl MessageBus for NatsBus {
    async fn publish(&self, topic: &str, payload: Vec<u8>) -> Result<(), AppError> {
        self.publish_with_headers(topic, payload, HashMap::new())
            .await
    }

    async fn publish_with_headers(
        &self,
        topic: &str,
        payload: Vec<u8>,
        headers: HashMap<String, String>,
    ) -> Result<(), AppError> {
        let mut nats_headers = async_nats::HeaderMap::new();
        for (k, v) in headers {
            // A forwarded message may carry the source stream's expectation.
            if k.eq_ignore_ascii_case(async_nats::header::NATS_EXPECTED_STREAM.as_ref()) {
                continue;
            }
            let name = k.parse::<async_nats::HeaderName>().map_err(|e| {
                AppError::new(
                    ErrorCode::MqPublishFailed,
                    format!("invalid NATS header name: {e}"),
                )
            })?;
            let value = v.parse::<async_nats::HeaderValue>().map_err(|e| {
                AppError::new(
                    ErrorCode::MqPublishFailed,
                    format!("invalid NATS header value: {e}"),
                )
            })?;
            nats_headers.insert(name, value);
        }

        let publish = async_nats::jetstream::context::Publish::build()
            .headers(nats_headers)
            .expected_stream(&self.stream_name)
            .payload(payload.into());

        let ack = self
            .jetstream
            .send_publish(self.subject(topic), publish)
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::MqPublishFailed,
                    format!("nats publish failed: {e}"),
                )
            })?
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::MqPublishFailed,
                    format!("nats publish ack failed: {e}"),
                )
            })?;
        if ack.stream != self.stream_name {
            return Err(AppError::new(
                ErrorCode::MqPublishFailed,
                format!(
                    "expected stream {}, got acknowledgement from {}",
                    self.stream_name, ack.stream
                ),
            ));
        }
        metrics::counter!("mq_messages_published_total", "backend" => "nats", "topic" => topic.to_string())
            .increment(1);
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<MessageReceiver, AppError> {
        let closed = || AppError::new(ErrorCode::MqSubscribeFailed, "NATS bus closed");
        if self.shutdown.is_cancelled() {
            return Err(closed());
        }
        let stream = self
            .jetstream
            .get_stream(&self.stream_name)
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::MqSubscribeFailed,
                    format!("nats get stream failed: {e}"),
                )
            })?;

        // WorkQueue forbids overlapping filters. Reuse a compatible old
        // durable without modifying its settings or losing pending messages.
        use jetstream::stream::ConsumerErrorKind;
        let subject = self.subject(topic);
        let legacy_name = format!("{}-{}", self.consumer_group, topic.replace('.', "-"));
        let legacy = match self
            .jetstream
            .get_consumer_from_stream::<jetstream::consumer::pull::Config, _, _>(
                legacy_name,
                &self.stream_name,
            )
            .await
        {
            Ok(existing) => has_filter(&existing, &subject).then_some(existing),
            Err(e) => match e.kind() {
                ConsumerErrorKind::JetStream(error) if error.code() == 404 => None,
                ConsumerErrorKind::InvalidName => None,
                _ => {
                    return Err(AppError::new(
                        ErrorCode::MqSubscribeFailed,
                        format!("nats consumer lookup failed: {e}"),
                    ));
                }
            },
        };
        let consumer = if let Some(legacy) = legacy {
            legacy
        } else {
            let consumer_name = durable_name(&self.consumer_group, topic);
            if !self.create_consumer {
                stream
                    .get_consumer::<jetstream::consumer::pull::Config>(&consumer_name)
                    .await
                    .map_err(|e| {
                        AppError::new(
                            ErrorCode::MqSubscribeFailed,
                            format!("NATS consumer lookup failed: {e}"),
                        )
                    })?
            } else {
                stream
                    .get_or_create_consumer(
                        &consumer_name,
                        jetstream::consumer::pull::Config {
                            durable_name: Some(consumer_name.clone()),
                            filter_subject: subject.clone(),
                            ack_policy: jetstream::consumer::AckPolicy::Explicit,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|e| {
                        AppError::new(
                            ErrorCode::MqSubscribeFailed,
                            format!("nats consumer create failed: {e}"),
                        )
                    })?
            }
        };

        let messages = consumer_stream(&consumer, &subject)?
            .messages()
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::MqSubscribeFailed,
                    format!("nats receive failed: {e}"),
                )
            })?;
        let messages = Arc::new(PullStream {
            stream: std::sync::Mutex::new(Some(messages)),
            runtime: tokio::runtime::Handle::current(),
        });
        let mut readers = self.readers.lock().unwrap();
        if self.shutdown.is_cancelled() {
            return Err(closed());
        }
        readers.retain(|slot| slot.strong_count() != 0);
        readers.push(Arc::downgrade(&messages));
        Ok(MessageReceiver::new(Box::new(NatsReceiver {
            prefix: self.prefix.clone(),
            subscription: topic.into(),
            scope_by_consumer: stream.cached_info().config.retention
                != jetstream::stream::RetentionPolicy::WorkQueue,
            messages,
            pending: self.pending.clone(),
            shutdown: self.shutdown.clone(),
        })))
    }

    async fn ack(&self, topic: &str, msg_id: &str) -> Result<(), AppError> {
        self.pending
            .confirm(msg_id, |handle| async move {
                if topic != handle.topic && topic != &*handle.subscription {
                    return Err(AppError::new(
                        ErrorCode::InvalidArgument,
                        "JetStream acknowledgement topic does not match delivery",
                    ));
                }
                handle.acker.double_ack().await.map_err(|e| {
                    AppError::new(ErrorCode::Internal, format!("nats ack failed: {e}"))
                })
            })
            .await
    }

    async fn health_check(&self) -> Result<bool, AppError> {
        Ok(!self.shutdown.is_cancelled()
            && matches!(
                self.client.connection_state(),
                async_nats::connection::State::Connected
            ))
    }

    async fn close(&self) -> Result<(), AppError> {
        self.stop_readers();
        self.pending.entries.lock().await.clear();
        if !self.owns_client {
            return Ok(());
        }
        self.client
            .drain()
            .await
            .map_err(|e| AppError::new(ErrorCode::Internal, format!("nats drain failed: {e}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_ack_is_retryable_and_late_success_preserves_redelivery() {
        let pending = PendingAcks::new(1, Duration::from_secs(60));
        pending.track("stream:42", 1).await;
        let failure = pending
            .confirm("stream:42", |_| async {
                Err(AppError::new(ErrorCode::Internal, "lost ack"))
            })
            .await;
        assert!(failure.is_err());
        let redelivery = &pending;
        pending
            .confirm("stream:42", |handle| async move {
                assert_eq!(*handle, 1);
                redelivery.track("stream:42", 2).await;
                Ok(())
            })
            .await
            .unwrap();
        pending
            .confirm("stream:42", |handle| async move {
                assert_eq!(*handle, 2);
                Ok(())
            })
            .await
            .unwrap();
        assert!(
            pending
                .confirm("stream:42", |_| async { Ok(()) })
                .await
                .is_err()
        );
        assert!(pending.entries.lock().await.is_empty());
    }

    #[tokio::test]
    async fn pending_capacity_applies_backpressure_until_expiry() {
        let pending = PendingAcks::new(1, Duration::from_secs(60));
        pending.track("first", 1).await;
        let next = pending.track("second", 2);
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        pending.entries.lock().await.get_mut("first").unwrap().0 -= Duration::from_secs(61);
        assert!(
            pending
                .confirm("first", |_| async { Ok(()) })
                .await
                .is_err()
        );
        pending.expire().await;
        tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap();
        assert_eq!(pending.entries.lock().await.len(), 1);
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn jetstream_redelivery_preserves_id_and_confirms_ack() {
        let config = NatsConfig {
            url: std::env::var("RINFRA_TEST_NATS_URL").unwrap(),
            stream_name: format!("TEST_{}", uuid::Uuid::new_v4().simple()),
            max_pending_acks: 1,
            ..Default::default()
        };
        let bus = NatsBus::connect(&config).await.unwrap();
        let stream = bus
            .jetstream()
            .get_stream(&config.stream_name)
            .await
            .unwrap();
        let topic = "events";
        stream
            .create_consumer(jetstream::consumer::pull::Config {
                durable_name: Some(format!("{}-{topic}", config.consumer_group)),
                filter_subject: bus.subject(topic),
                ack_wait: Duration::from_millis(300),
                max_ack_pending: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut rx = bus.subscribe(topic).await.unwrap();
        bus.publish(topic, b"payload".to_vec()).await.unwrap();
        let timeout = Duration::from_secs(5);
        let first = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        let retry = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.id, retry.id);
        assert_eq!(first.id, format!("{}:1", config.stream_name));
        assert_eq!(NatsBus::stream_message_id(&first), first.id);
        assert_eq!(first.created_at, retry.created_at);
        assert_eq!(retry.payload, b"payload");
        assert!(retry.headers.is_empty());
        assert_eq!(bus.pending.entries.lock().await.len(), 1);
        bus.ack(topic, &retry.id).await.unwrap();
        assert!(bus.pending.entries.lock().await.is_empty());
        assert!(bus.ack(topic, &retry.id).await.is_err());
        assert!(
            tokio::time::timeout(Duration::from_millis(650), rx.recv())
                .await
                .is_err()
        );
        // A pre-upgrade durable owns the dotted subject. A colliding name
        // must not take it over or change its filter.
        let dotted = "order.created";
        let hyphen = "order-created";
        stream
            .create_consumer(jetstream::consumer::pull::Config {
                durable_name: Some(format!("{}-{hyphen}", config.consumer_group)),
                filter_subject: bus.subject(dotted),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut b = bus.subscribe(hyphen).await.unwrap();
        let mut a = bus.subscribe(dotted).await.unwrap();
        bus.publish(dotted, vec![1]).await.unwrap();
        bus.publish(hyphen, vec![2]).await.unwrap();
        let msg = tokio::time::timeout(timeout, b.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.topic, hyphen);
        assert_eq!(msg.payload, [2]);
        assert_eq!(
            bus.ack(dotted, &msg.id).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        bus.ack(&msg.topic, &msg.id).await.unwrap();
        let msg = tokio::time::timeout(timeout, a.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.topic, dotted);
        assert_eq!(msg.payload, [1]);
        bus.ack(dotted, &msg.id).await.unwrap();
        stream
            .create_consumer(jetstream::consumer::pull::Config {
                durable_name: Some(durable_name(&config.consumer_group, "bad")),
                filter_subject: bus.subject("other"),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(bus.subscribe("bad").await.is_err());
        bus.jetstream()
            .delete_stream(&config.stream_name)
            .await
            .unwrap();
        bus.close().await.unwrap();
        assert!(rx.recv().await.is_none());
    }

    async fn external_stream() -> (async_nats::Client, NatsConfig, jetstream::stream::Stream) {
        let client = async_nats::connect(std::env::var("RINFRA_TEST_NATS_URL").unwrap())
            .await
            .unwrap();
        let name = format!("HOST_{}", uuid::Uuid::new_v4().simple());
        let config = NatsConfig {
            stream_name: name.clone(),
            subject_prefix: format!("host.{name}"),
            create_stream: false,
            ..Default::default()
        };
        let stream = jetstream::new(client.clone())
            .create_stream(jetstream::stream::Config {
                name,
                subjects: vec![format!("{}.>", config.subject_prefix)],
                ..Default::default()
            })
            .await
            .unwrap();
        (client, config, stream)
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn receiver_can_be_dropped_on_a_host_thread_without_tokio() {
        let (client, config, _) = external_stream().await;
        let bus = NatsBus::from_client(client.clone(), &config).await.unwrap();
        let receiver = bus.subscribe("events").await.unwrap();
        std::thread::spawn(move || drop(receiver)).join().unwrap();
        bus.close().await.unwrap();
        jetstream::new(client)
            .delete_stream(config.stream_name)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn stopping_the_host_stops_nats_pulls_but_allows_in_flight_acks() {
        let (client, config, mut stream) = external_stream().await;
        let mut cfg = rinfra_core::RinfraConfig::default();
        cfg.plugins.mq.backend = rinfra_core::config::MqBackend::Nats;
        cfg.plugins.mq.nats = config.clone();
        let mut host = crate::Infrastructure::builder()
            .config(cfg)
            .provide("mq.nats", client.clone())
            .build()
            .await
            .unwrap();
        let state = host.state();
        let bus = state.message_bus().unwrap();
        let mut rx = bus.subscribe("events").await.unwrap();
        bus.publish("events", vec![42]).await.unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let adapter = state.get::<Arc<NatsBus>>().unwrap();
        let stream_slot = adapter.readers.lock().unwrap()[0].upgrade().unwrap();
        let mut waiting = bus.subscribe("events").await.unwrap();
        let blocked = waiting.recv();
        tokio::pin!(blocked);
        assert!(futures_util::poll!(&mut blocked).is_pending());
        host.stop_accepting();
        // The first receiver is idle. Its SDK stream must stop even if the
        // application never calls recv() again.
        assert!(stream_slot.stream.lock().unwrap().is_none());
        assert!(
            tokio::time::timeout(Duration::from_secs(1), blocked)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .unwrap()
                .is_none()
        );
        assert!(bus.subscribe("late").await.is_err());
        bus.ack(&msg.topic, &msg.id).await.unwrap();
        host.shutdown().await.unwrap();
        assert!(bus.subscribe("late").await.is_err());
        assert_eq!(stream.info().await.unwrap().state.consumer_count, 1);
        jetstream::new(client)
            .delete_stream(config.stream_name)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn wrong_stream_rejects_both_publish_paths_before_storage() {
        let (client, mut config, mut primary) = external_stream().await;
        let js = jetstream::new(client.clone());
        let other_name = format!("OTHER_{}", config.stream_name);
        config.subject_prefix = format!("other.{other_name}");
        let mut other = js
            .create_stream(jetstream::stream::Config {
                name: other_name.clone(),
                subjects: vec![format!("{}.>", config.subject_prefix)],
                ..Default::default()
            })
            .await
            .unwrap();
        let bus = NatsBus::from_client(client, &config).await.unwrap();
        let headers = HashMap::from([("Nats-Expected-Stream".into(), other_name.clone())]);
        for result in [
            bus.publish("events", vec![1]).await,
            bus.publish_with_headers("events", vec![2], headers).await,
        ] {
            assert_eq!(result.unwrap_err().code, ErrorCode::MqPublishFailed);
        }
        assert_eq!(primary.info().await.unwrap().state.messages, 0);
        assert_eq!(other.info().await.unwrap().state.messages, 0);
        bus.close().await.unwrap();
        js.delete_stream(other_name).await.unwrap();
        js.delete_stream(config.stream_name).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn overlapping_consumers_ack_their_own_delivery() {
        let (client, config, stream) = external_stream().await;
        let bus = NatsBus::from_client(client, &config).await.unwrap();
        let topic = "orders.created";
        let filter = "orders.*";
        let mut exact = bus.subscribe(topic).await.unwrap();
        let mut wildcard = bus.subscribe(filter).await.unwrap();
        let headers = HashMap::from([
            ("Nats-Expected-Stream".into(), "previous".into()),
            ("traceparent".into(), "abc".into()),
        ]);
        bus.publish_with_headers(topic, vec![42], headers)
            .await
            .unwrap();
        let timeout = Duration::from_secs(5);
        let one = tokio::time::timeout(timeout, exact.recv())
            .await
            .unwrap()
            .unwrap();
        let two = tokio::time::timeout(timeout, wildcard.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            one.headers,
            HashMap::from([("traceparent".into(), "abc".into())])
        );
        assert_eq!(one.topic, two.topic);
        assert_ne!(one.id, two.id);
        let event = NatsBus::stream_message_id(&one);
        assert_eq!(event, NatsBus::stream_message_id(&two));
        assert_eq!(event, format!("{}:1", config.stream_name));
        assert!(bus.ack(topic, event).await.is_err());

        let exact_name = durable_name(&config.consumer_group, topic);
        let wildcard_name = durable_name(&config.consumer_group, filter);
        bus.ack(&one.topic, &one.id).await.unwrap();
        assert_eq!(
            stream
                .consumer_info(&exact_name)
                .await
                .unwrap()
                .num_ack_pending,
            0
        );
        assert_eq!(
            stream
                .consumer_info(&wildcard_name)
                .await
                .unwrap()
                .num_ack_pending,
            1
        );
        bus.ack(filter, &two.id).await.unwrap();
        assert_eq!(
            stream
                .consumer_info(&wildcard_name)
                .await
                .unwrap()
                .num_ack_pending,
            0
        );
        bus.jetstream()
            .delete_stream(config.stream_name)
            .await
            .unwrap();
        bus.close().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn incompatible_ack_policies_are_rejected_without_changing_host_consumers() {
        use jetstream::consumer::AckPolicy;
        let (client, mut config, mut stream) = external_stream().await;
        for (topic, name, policy) in [
            (
                "batch",
                format!("{}-batch", config.consumer_group),
                AckPolicy::All,
            ),
            (
                "auto",
                durable_name(&config.consumer_group, "auto"),
                AckPolicy::None,
            ),
        ] {
            stream
                .create_consumer(jetstream::consumer::pull::Config {
                    durable_name: Some(name.clone()),
                    filter_subject: format!("{}.{topic}", config.subject_prefix),
                    ack_policy: policy,
                    ..Default::default()
                })
                .await
                .unwrap();
            for create in [true, false] {
                config.create_consumer = create;
                let bus = NatsBus::from_client(client.clone(), &config).await.unwrap();
                let err = bus
                    .subscribe(topic)
                    .await
                    .err()
                    .expect("unsafe subscription");
                assert_eq!(err.code, ErrorCode::MqSubscribeFailed);
                assert!(err.message.contains("AckPolicy::Explicit"));
                bus.close().await.unwrap();
            }
            assert_eq!(
                stream.consumer_info(name).await.unwrap().config.ack_policy,
                policy
            );
        }
        assert_eq!(stream.info().await.unwrap().state.consumer_count, 2);
        jetstream::new(client)
            .delete_stream(config.stream_name)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn headers_only_consumers_are_rejected_before_delivery() {
        let (client, mut config, mut stream) = external_stream().await;
        for (topic, name) in [
            ("legacy", format!("{}-legacy", config.consumer_group)),
            ("current", durable_name(&config.consumer_group, "current")),
        ] {
            let mut consumer = stream
                .create_consumer(jetstream::consumer::pull::Config {
                    durable_name: Some(name),
                    filter_subject: format!("{}.{topic}", config.subject_prefix),
                    headers_only: true,
                    ..Default::default()
                })
                .await
                .unwrap();
            for create in [true, false] {
                config.create_consumer = create;
                let bus = NatsBus::from_client(client.clone(), &config).await.unwrap();
                bus.publish(topic, vec![42]).await.unwrap();
                let err = bus.subscribe(topic).await.err().expect("missing payloads");
                assert_eq!(err.code, ErrorCode::MqSubscribeFailed);
                assert!(err.message.contains("headers_only"));
                bus.close().await.unwrap();
            }
            let info = consumer.info().await.unwrap();
            assert!(info.config.headers_only);
            assert_eq!(info.delivered.consumer_sequence, 0);
            assert_eq!(info.num_pending, 2);
        }
        assert_eq!(stream.info().await.unwrap().state.consumer_count, 2);
        jetstream::new(client)
            .delete_stream(config.stream_name)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn pulls_respect_host_batch_byte_and_expiry_limits() {
        let (client, mut config, stream) = external_stream().await;
        for (topic, name, batch) in [
            ("legacy", format!("{}-legacy", config.consumer_group), 10),
            (
                "current",
                durable_name(&config.consumer_group, "current"),
                1,
            ),
        ] {
            let mut consumer = stream
                .create_consumer(jetstream::consumer::pull::Config {
                    durable_name: Some(name),
                    filter_subject: format!("{}.{topic}", config.subject_prefix),
                    max_batch: batch,
                    max_bytes: 1024,
                    max_expires: Duration::from_secs(1),
                    ..Default::default()
                })
                .await
                .unwrap();
            let original = consumer.cached_info().config.clone();
            config.create_consumer = topic == "legacy";
            let bus = NatsBus::from_client(client.clone(), &config).await.unwrap();
            let mut rx = bus.subscribe(topic).await.unwrap();
            // Exercise multiple pulls, including a real empty payload.
            for payload in [vec![], vec![42; 512], vec![1; 512]] {
                bus.publish(topic, payload.clone()).await.unwrap();
                let msg = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(msg.payload, payload);
                bus.ack(topic, &msg.id).await.unwrap();
            }
            let info = consumer.info().await.unwrap();
            assert_eq!(info.config, original);
            assert_eq!(info.num_ack_pending, 0);
            assert_eq!(info.ack_floor.consumer_sequence, 3);
            bus.close().await.unwrap();
        }
        jetstream::new(client)
            .delete_stream(config.stream_name)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated JetStream server at RINFRA_TEST_NATS_URL"]
    async fn existing_resources_and_host_client_remain_host_owned() {
        let client = async_nats::connect(std::env::var("RINFRA_TEST_NATS_URL").unwrap())
            .await
            .unwrap();
        let js = jetstream::new(client.clone());
        let name = format!("EXTERNAL_{}", uuid::Uuid::new_v4().simple());
        let config = NatsConfig {
            stream_name: name.clone(),
            subject_prefix: format!("host.{name}"),
            create_stream: false,
            create_consumer: false,
            ..Default::default()
        };
        assert!(NatsBus::from_client(client.clone(), &config).await.is_err());
        let stream = js
            .create_stream(jetstream::stream::Config {
                name: name.clone(),
                subjects: vec![format!("host.{name}.events")],
                ..Default::default()
            })
            .await
            .unwrap();
        let bus = NatsBus::from_client(client.clone(), &config).await.unwrap();
        assert!(bus.subscribe("events").await.is_err());
        assert_eq!(
            js.get_stream(&name)
                .await
                .unwrap()
                .cached_info()
                .state
                .consumer_count,
            0
        );
        stream
            .create_consumer(jetstream::consumer::pull::Config {
                durable_name: Some(format!("{}-events", config.consumer_group)),
                filter_subject: format!("host.{name}.events"),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut rx = bus.subscribe("events").await.unwrap();
        bus.publish("events", vec![42]).await.unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.topic, "events");
        assert_eq!(msg.payload, [42]);
        bus.ack(&msg.topic, &msg.id).await.unwrap();
        bus.close().await.unwrap();
        assert!(rx.recv().await.is_none());
        client.flush().await.unwrap();
        js.delete_stream(&name).await.unwrap();
    }

    #[test]
    fn consumer_names_and_delivery_filters_isolate_topics() {
        assert_ne!(durable_name("a", "b.c"), durable_name("a", "b-c"));
        assert_ne!(durable_name("a-b", "c"), durable_name("a", "b-c"));
        assert!(matches_subscription("a.*", "a.b"));
        assert!(matches_subscription("a.>", "a.b.c"));
        assert!(!matches_subscription("a.>", "a"));
        assert!(!matches_subscription("a.*", "a.b.c"));
        assert!(!matches_subscription("a-b", "a.b"));
    }

    #[test]
    fn test_subject_mapping() {
        let mut cfg = NatsConfig::default();
        assert_eq!(subject_prefix(&cfg).unwrap(), "rinfra.");
        cfg.subject_prefix = "custom.events".into();
        assert_eq!(subject_prefix(&cfg).unwrap(), "custom.events.");
        cfg.subject_prefix = "bad.*".into();
        assert!(subject_prefix(&cfg).is_err());
        cfg.subject_prefix.clear();
        assert!(subject_prefix(&cfg).is_err());
        cfg.create_stream = false;
        assert_eq!(subject_prefix(&cfg).unwrap(), "");
    }
}
