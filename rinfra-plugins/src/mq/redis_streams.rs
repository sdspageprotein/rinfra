use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify, oneshot, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use rinfra_core::config::RedisStreamMqConfig;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::mq::{Message, MessageBus, MessageReceiver, MessageReceiverImpl};

use redis::AsyncCommands;

#[derive(Clone)]
pub struct RedisStreamBus {
    client: redis::Client,
    conn: redis::aio::ConnectionManager,
    config: RedisStreamMqConfig,
    created_groups: Arc<Mutex<HashSet<String>>>,
    pending: LocalPending,
    shutdown: CancellationToken,
    readers: watch::Sender<()>,
}

// One bounded local reservation per stream entry. Redis remains authoritative
// for redelivery. A paused batch cannot keep reclaiming its own entries forever.
type LocalPending = Arc<std::sync::Mutex<HashMap<(String, String), Reservation>>>;

struct Reservation {
    owner: Arc<()>,
    since: Instant,
}

struct Batch {
    messages: VecDeque<Message>,
    keys: Vec<(String, String)>,
    owner: Arc<()>,
    pending: LocalPending,
}

impl Batch {
    fn new(
        pending: &LocalPending,
        topic: &str,
        claim_idle_ms: u64,
        entries: impl IntoIterator<Item = redis::streams::StreamId>,
    ) -> Self {
        let mut messages = VecDeque::new();
        let mut keys = Vec::new();
        let owner = Arc::new(());
        // Preserve a short processing window even with a very aggressive
        // Redis reclaim interval. Cancellation releases the batch immediately.
        let idle = std::time::Duration::from_millis(claim_idle_ms.max(1000));
        for entry in entries {
            let Some(message) = parse_stream_entry(topic, &entry) else {
                warn!(topic, id = %entry.id, "invalid Redis stream topic or payload, leaving entry pending");
                continue;
            };
            let key = (topic.to_owned(), entry.id.clone());
            let mut active = pending.lock().unwrap();
            if active.get(&key).is_some_and(|r| r.since.elapsed() < idle) {
                continue;
            }
            active.insert(
                key.clone(),
                Reservation {
                    owner: owner.clone(),
                    since: Instant::now(),
                },
            );
            drop(active);
            keys.push(key);
            messages.push_back(message);
        }
        Self {
            messages,
            keys,
            owner,
            pending: pending.clone(),
        }
    }

    fn take_next(&mut self) -> Option<Message> {
        while let Some(message) = self.messages.pop_front() {
            let key = &self.keys[self.keys.len() - self.messages.len() - 1];
            let mut active = self.pending.lock().unwrap();
            if let Some(entry) = active.get_mut(key)
                && Arc::ptr_eq(&entry.owner, &self.owner)
            {
                entry.since = Instant::now();
                return Some(message);
            }
            // An ACK or a newer batch already took this entry.
        }
        None
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        let mut pending = self.pending.lock().unwrap();
        for key in &self.keys {
            if pending
                .get(key)
                .is_some_and(|r| Arc::ptr_eq(&r.owner, &self.owner))
            {
                pending.remove(key);
            }
        }
    }
}

// recv takes &mut self, so only the latest request can be live. Reuse a
// pending BLOCK across short timeouts without queueing cancelled requests.
#[derive(Default)]
struct Demand {
    reply: std::sync::Mutex<Option<oneshot::Sender<Batch>>>,
    wake: Notify,
}

impl Demand {
    fn request(&self) -> oneshot::Receiver<Batch> {
        let (tx, rx) = oneshot::channel();
        *self.reply.lock().unwrap() = Some(tx);
        self.wake.notify_one();
        rx
    }

    fn active(&self) -> bool {
        self.reply
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|tx| !tx.is_closed())
    }

    fn deliver(&self, batch: Batch) {
        let reply = self.reply.lock().unwrap().take();
        if let Some(reply) = reply {
            let _ = reply.send(batch);
        }
    }
}

struct StreamReceiver {
    demand: Arc<Demand>,
    batch: Option<Batch>,
    shutdown: CancellationToken,
}

impl Drop for StreamReceiver {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[async_trait]
impl MessageReceiverImpl for StreamReceiver {
    async fn recv(&mut self) -> Option<Message> {
        loop {
            if self.shutdown.is_cancelled() {
                self.batch = None;
                return None;
            }
            if let Some(message) = self.batch.as_mut().and_then(Batch::take_next) {
                metrics::counter!("mq_messages_consumed_total", "topic" => message.topic.clone())
                    .increment(1);
                return Some(message);
            }
            self.batch = None;
            // The reply belongs to this future. A timeout drops even an
            // already-sent batch, without requiring the receiver to be dropped.
            self.batch = Some(tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => return None,
                batch = self.demand.request() => batch.ok()?,
            });
        }
    }
}

impl RedisStreamBus {
    pub async fn connect(config: &RedisStreamMqConfig) -> Result<Self, AppError> {
        let client = redis::Client::open(config.url.as_str()).map_err(|e| {
            AppError::new(
                ErrorCode::Internal,
                format!("redis client open failed: {e}"),
            )
        })?;

        Self::from_client(client, config).await
    }

    /// Use this client for both a command manager and dedicated blocking readers.
    pub async fn from_client(
        client: redis::Client,
        config: &RedisStreamMqConfig,
    ) -> Result<Self, AppError> {
        if config.batch_size == 0 || config.claim_idle_ms == 0 {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "batch_size and claim_idle_ms must be positive",
            ));
        }
        let conn = redis::aio::ConnectionManager::new(client.clone())
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::Internal,
                    format!("redis connection manager failed: {e}"),
                )
            })?;

        Ok(Self {
            client,
            conn,
            config: config.clone(),
            created_groups: Arc::default(),
            pending: Arc::default(),
            shutdown: CancellationToken::new(),
            readers: watch::channel(()).0,
        })
    }

    /// Open dedicated connections through this client for blocking reads.
    pub fn client(&self) -> &redis::Client {
        &self.client
    }

    /// Shared multiplexed connection for nonblocking commands.
    pub fn connection(&self) -> redis::aio::ConnectionManager {
        self.conn.clone()
    }

    pub(crate) fn stop_readers(&self) {
        self.shutdown.cancel();
    }

    pub fn stream_key(topic: &str) -> String {
        format!("rinfra:mq:{topic}")
    }

    async fn read_stream(
        &self,
        topic: String,
        mut conn: redis::aio::ConnectionManager,
        demand: Arc<Demand>,
    ) {
        let stream_key = Self::stream_key(&topic);
        let claim_idle_ms = self.config.claim_idle_ms;
        let group_name = self.config.group_name.clone();
        let consumer_name = self.config.consumer_name.clone();
        let block_ms = match self.config.block_ms {
            0 => 2000,
            ms => ms.min(2000),
        };
        let batch_size = self.config.batch_size.max(1);
        let mut cursor = String::from("0-0");
        let mut can_claim = true;
        let mut next_scan = tokio::time::Instant::now();
        // Finish at most one in-flight Redis command after cancellation.
        // Dropping a BLOCK future and issuing more reads on the same socket
        // would queue commands whose results no receiver can observe.
        loop {
            while !demand.active() {
                demand.wake.notified().await;
            }
            if can_claim && tokio::time::Instant::now() >= next_scan {
                let claim: redis::RedisResult<redis::streams::StreamAutoClaimReply> = conn
                    .xautoclaim_options(
                        &stream_key,
                        &group_name,
                        &consumer_name,
                        claim_idle_ms,
                        &cursor,
                        redis::streams::StreamAutoClaimOptions::default().count(batch_size),
                    )
                    .await;
                match claim {
                    Ok(reply) => {
                        cursor = reply.next_stream_id;
                        let batch = Batch::new(&self.pending, &topic, claim_idle_ms, reply.claimed);
                        if !batch.messages.is_empty() {
                            demand.deliver(batch);
                            continue;
                        }
                        if cursor != "0-0" {
                            continue;
                        }
                    }
                    Err(e) if e.to_string().contains("unknown command") => {
                        warn!("pending recovery requires Redis 6.2+; consuming new messages only");
                        can_claim = false;
                    }
                    Err(e) => {
                        warn!(error = %e, stream = %stream_key, "xautoclaim failed")
                    }
                }
                next_scan = tokio::time::Instant::now()
                    + std::time::Duration::from_millis(claim_idle_ms.clamp(100, 5000));
            }

            if !demand.active() {
                continue;
            }
            let result: Result<redis::streams::StreamReadReply, redis::RedisError> =
                redis::cmd("XREADGROUP")
                    .arg("GROUP")
                    .arg(&group_name)
                    .arg(&consumer_name)
                    .arg("COUNT")
                    .arg(batch_size)
                    .arg("BLOCK")
                    .arg(block_ms)
                    .arg("STREAMS")
                    .arg(&stream_key)
                    .arg(">")
                    .query_async(&mut conn)
                    .await;

            match result {
                Ok(reply) => {
                    let entries = reply.keys.into_iter().flat_map(|stream| stream.ids);
                    let batch = Batch::new(&self.pending, &topic, claim_idle_ms, entries);
                    if !batch.messages.is_empty() {
                        demand.deliver(batch);
                        continue;
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    if msg.contains("NOGROUP") {
                        self.created_groups.lock().await.remove(&stream_key);
                        if let Err(e) = self.ensure_group(&stream_key).await {
                            warn!(error = %e, "failed to recreate consumer group");
                        }
                        cursor = String::from("0-0");
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        continue;
                    }
                    error!(error = %e, stream = %stream_key, "xreadgroup failed");
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
            }
        }
    }

    async fn ensure_group(&self, stream_key: &str) -> Result<(), AppError> {
        {
            let groups = self.created_groups.lock().await;
            if groups.contains(stream_key) {
                return Ok(());
            }
        }

        let mut conn = self.conn.clone();
        let result: Result<String, redis::RedisError> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(stream_key)
            .arg(&self.config.group_name)
            .arg("0")
            .arg("MKSTREAM")
            .query_async(&mut conn)
            .await;

        match result {
            Ok(_) => {
                debug!(stream = stream_key, group = %self.config.group_name, "consumer group created");
            }
            Err(e) => {
                let msg = e.to_string();
                if !msg.contains("BUSYGROUP") {
                    return Err(AppError::new(
                        ErrorCode::Internal,
                        format!("xgroup create failed: {e}"),
                    ));
                }
            }
        }

        self.created_groups
            .lock()
            .await
            .insert(stream_key.to_string());
        Ok(())
    }
}

#[async_trait]
impl MessageBus for RedisStreamBus {
    async fn publish(&self, topic: &str, payload: Vec<u8>) -> Result<(), AppError> {
        let stream_key = Self::stream_key(topic);
        self.ensure_group(&stream_key).await?;

        let mut conn = self.conn.clone();
        let mut cmd = redis::cmd("XADD");
        cmd.arg(&stream_key);

        if let Some(max_len) = self.config.max_len {
            cmd.arg("MAXLEN").arg("~").arg(max_len);
        }

        cmd.arg("*")
            .arg("topic")
            .arg(topic)
            .arg("payload")
            .arg(&payload);

        let _: String = cmd.query_async(&mut conn).await.map_err(|e| {
            AppError::new(
                ErrorCode::MqPublishFailed,
                format!("redis xadd failed: {e}"),
            )
        })?;
        metrics::counter!("mq_messages_published_total", "backend" => "redis_stream", "topic" => topic.to_string())
            .increment(1);
        Ok(())
    }

    async fn publish_with_headers(
        &self,
        topic: &str,
        payload: Vec<u8>,
        headers: HashMap<String, String>,
    ) -> Result<(), AppError> {
        let stream_key = Self::stream_key(topic);
        self.ensure_group(&stream_key).await?;

        let mut conn = self.conn.clone();
        let mut cmd = redis::cmd("XADD");
        cmd.arg(&stream_key);

        if let Some(max_len) = self.config.max_len {
            cmd.arg("MAXLEN").arg("~").arg(max_len);
        }

        cmd.arg("*")
            .arg("topic")
            .arg(topic)
            .arg("payload")
            .arg(&payload);

        let headers_json = serde_json::to_string(&headers).unwrap_or_default();
        cmd.arg("headers").arg(&headers_json);

        let _: String = cmd.query_async(&mut conn).await.map_err(|e| {
            AppError::new(
                ErrorCode::MqPublishFailed,
                format!("redis xadd failed: {e}"),
            )
        })?;
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<MessageReceiver, AppError> {
        let stream_key = Self::stream_key(topic);
        let closed = || AppError::new(ErrorCode::MqSubscribeFailed, "redis stream bus closed");
        let active = self.readers.subscribe();
        let conn = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => return Err(closed()),
            result = async {
                self.ensure_group(&stream_key).await?;
                // BLOCK must not stall publishes, ACKs or health probes.
                redis::aio::ConnectionManager::new(self.client.clone()).await
                    .map_err(|e| AppError::new(ErrorCode::MqSubscribeFailed, e.to_string()))
            } => result?,
        };
        if self.shutdown.is_cancelled() {
            return Err(closed());
        }
        let demand = Arc::new(Demand::default());
        let shutdown = self.shutdown.child_token();
        let receiver = StreamReceiver {
            demand: demand.clone(),
            batch: None,
            shutdown: shutdown.clone(),
        };
        let bus = self.clone();
        let topic = topic.to_owned();
        tokio::spawn(async move {
            let _active = active;
            let _close = shutdown.clone().drop_guard();
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {}
                _ = bus.read_stream(topic, conn, demand) => {}
            }
        });
        Ok(MessageReceiver::new(Box::new(receiver)))
    }

    async fn ack(&self, topic: &str, msg_id: &str) -> Result<(), AppError> {
        let stream_key = Self::stream_key(topic);
        let mut conn = self.conn.clone();

        let acknowledged: i64 = redis::cmd("XACK")
            .arg(&stream_key)
            .arg(&self.config.group_name)
            .arg(msg_id)
            .query_async(&mut conn)
            .await
            .map_err(|e| AppError::new(ErrorCode::Internal, format!("redis xack failed: {e}")))?;
        self.pending
            .lock()
            .unwrap()
            .remove(&(topic.to_owned(), msg_id.to_owned()));
        if acknowledged == 0 {
            // Keep retries idempotent when an earlier ACK already succeeded.
            debug!(stream = %stream_key, msg_id, "no pending entry to acknowledge");
        }
        Ok(())
    }

    async fn health_check(&self) -> Result<bool, AppError> {
        let mut conn = self.conn.clone();
        let pong: Result<String, _> = redis::cmd("PING").query_async(&mut conn).await;
        match pong {
            Ok(ref s) if s == "PONG" => Ok(true),
            Ok(_) => Ok(true),
            Err(e) => {
                warn!(error = %e, "redis streams health check failed");
                Ok(false)
            }
        }
    }

    async fn close(&self) -> Result<(), AppError> {
        self.stop_readers();
        self.readers.closed().await;
        Ok(())
    }
}

fn parse_stream_entry(topic: &str, entry: &redis::streams::StreamId) -> Option<Message> {
    // Redis IDs are unique only within a stream. Never let a field redirect
    // ack(&msg.topic, &msg.id) to an unrelated stream with the same ID.
    if entry.contains_key("topic") && entry.get::<String>("topic").as_deref() != Some(topic) {
        return None;
    }
    let payload = entry.get::<Vec<u8>>("payload")?;

    let mut headers = HashMap::new();
    if let Some(headers_json) = entry.get::<String>("headers") {
        if let Ok(parsed) = serde_json::from_str::<HashMap<String, String>>(&headers_json) {
            headers = parsed;
        }
    }

    let timestamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    Some(Message {
        id: entry.id.clone(),
        topic: topic.to_owned(),
        payload,
        headers,
        created_at: timestamp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    fn entry() -> redis::streams::StreamId {
        redis::streams::StreamId {
            id: "1-0".into(),
            map: HashMap::from([("payload".into(), redis::Value::BulkString(vec![]))]),
        }
    }

    #[test]
    fn local_reservations_are_scoped_to_stream_and_batch_lifetime() {
        let pending = LocalPending::default();
        let first = Batch::new(&pending, "orders", 50, [entry()]);
        assert_eq!(first.messages.len(), 1);
        assert!(
            Batch::new(&pending, "orders", 50, [entry()])
                .messages
                .is_empty()
        );
        assert_eq!(
            Batch::new(&pending, "events", 50, [entry()]).messages.len(),
            1
        );
        drop(first);
        assert_eq!(
            Batch::new(&pending, "orders", 50, [entry()]).messages.len(),
            1
        );
        assert!(pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_recv_releases_a_reply_already_sent_by_the_reader() {
        let pending = LocalPending::default();
        let demand = Arc::new(Demand::default());
        let mut receiver = StreamReceiver {
            demand: demand.clone(),
            batch: None,
            shutdown: CancellationToken::new(),
        };
        let mut future = Box::pin(receiver.recv());
        tokio::select! {
            _ = &mut future => panic!("no reply yet"),
            _ = demand.wake.notified() => {}
        }
        let batch = Batch::new(&pending, "orders", 50, [entry()]);
        demand.deliver(batch);
        assert_eq!(pending.lock().unwrap().len(), 1);
        drop(future);
        assert!(pending.lock().unwrap().is_empty());
        assert!(receiver.batch.is_none());
    }

    #[test]
    fn an_expired_batch_cannot_deliver_or_remove_a_new_reservation() {
        let pending = LocalPending::default();
        let mut old = Batch::new(&pending, "orders", 50, [entry()]);
        pending.lock().unwrap().values_mut().next().unwrap().since =
            Instant::now() - Duration::from_secs(2);
        let mut new = Batch::new(&pending, "orders", 50, [entry()]);
        assert!(old.take_next().is_none());
        drop(old);
        assert_eq!(new.take_next().unwrap().id, "1-0");
        drop(new);
        assert!(pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    #[ignore = "requires Redis 6.2+ at localhost:6379"]
    async fn short_timeouts_reuse_a_blocked_read_for_the_next_live_request() {
        let bus = RedisStreamBus::connect(&RedisStreamMqConfig::default())
            .await
            .unwrap();
        let topic = uuid::Uuid::new_v4().to_string();
        let mut rx = bus.subscribe(&topic).await.unwrap();
        for _ in 0..3 {
            assert!(timeout(Duration::from_millis(50), rx.recv()).await.is_err());
        }
        let publish = async {
            sleep(Duration::from_millis(50)).await;
            bus.publish(&topic, vec![7]).await.unwrap();
        };
        let (msg, ()) = tokio::join!(timeout(Duration::from_secs(1), rx.recv()), publish);
        let msg = msg.unwrap().unwrap();
        assert_eq!(msg.payload, [7]);
        bus.ack(&topic, &msg.id).await.unwrap();
        bus.close().await.unwrap();
        let _: usize = bus
            .connection()
            .del(RedisStreamBus::stream_key(&topic))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Redis 6.2+ at localhost:6379"]
    async fn timed_out_receiver_does_not_hold_an_unread_delivery() {
        let bus = RedisStreamBus::connect(&RedisStreamMqConfig {
            claim_idle_ms: 100,
            block_ms: 500,
            batch_size: 1,
            ..Default::default()
        })
        .await
        .unwrap();
        let topic = uuid::Uuid::new_v4().to_string();
        let mut paused = bus.subscribe(&topic).await.unwrap();
        let mut peer = bus.subscribe(&topic).await.unwrap();
        assert!(
            timeout(Duration::from_millis(80), paused.recv())
                .await
                .is_err()
        );
        bus.publish(&topic, vec![42]).await.unwrap();
        let msg = timeout(Duration::from_secs(2), peer.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.payload, [42]);
        bus.ack(&topic, &msg.id).await.unwrap();
        assert!(bus.pending.lock().unwrap().is_empty());
        assert!(
            timeout(Duration::from_millis(200), paused.recv())
                .await
                .is_err()
        );
        bus.close().await.unwrap();
        let _: usize = bus
            .connection()
            .del(RedisStreamBus::stream_key(&topic))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Redis 6.2+ at localhost:6379"]
    async fn slow_receiver_does_not_queue_its_own_pending_messages() {
        let bus = RedisStreamBus::connect(&RedisStreamMqConfig {
            claim_idle_ms: 50,
            block_ms: 20,
            batch_size: 2,
            ..Default::default()
        })
        .await
        .unwrap();
        let topic = uuid::Uuid::new_v4().to_string();
        let mut rx = bus.subscribe(&topic).await.unwrap();
        for value in [1, 2] {
            bus.publish(&topic, vec![value]).await.unwrap();
        }
        sleep(Duration::from_millis(250)).await;
        let first = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.payload, [1]);
        // A second subscription to the same bus must not enqueue either the
        // handler's message or the other entry still buffered in this batch.
        let mut peer = bus.subscribe(&topic).await.unwrap();
        sleep(Duration::from_millis(100)).await;
        let wait = Duration::from_millis(250);
        assert!(timeout(wait, peer.recv()).await.is_err());
        bus.ack(&topic, &first.id).await.unwrap();
        let second = timeout(wait, rx.recv()).await.unwrap().unwrap();
        assert_eq!(second.payload, [2]);
        bus.ack(&topic, &second.id).await.unwrap();
        assert!(timeout(wait, rx.recv()).await.is_err());
        assert!(timeout(wait, peer.recv()).await.is_err());
        bus.close().await.unwrap();
        let _: usize = bus
            .connection()
            .del(RedisStreamBus::stream_key(&topic))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Redis 6.2+ at localhost:6379"]
    async fn plugin_shutdown_cancels_blocked_reads_and_closes_receivers() {
        use crate::plugin::builtin::RedisStreamBusPlugin;
        use rinfra_core::{PluginContext, PluginRegistry, RinfraConfig, config::MqBackend};

        let mut config = RinfraConfig::default();
        config.plugins.mq.backend = MqBackend::RedisStreams;
        let publisher = RedisStreamBus::connect(&config.plugins.mq.redis_streams)
            .await
            .unwrap();
        let mut ctx = PluginContext::new(config);
        let mut registry = PluginRegistry::new();
        registry
            .build_owned(vec![Box::new(RedisStreamBusPlugin::new())], &mut ctx)
            .await
            .unwrap();
        let bus = ctx.get::<Arc<RedisStreamBus>>().unwrap().clone();
        let topic = uuid::Uuid::new_v4().to_string();
        let mut rx = bus.subscribe(&topic).await.unwrap();
        assert!(timeout(Duration::from_millis(50), rx.recv()).await.is_err());
        registry.shutdown_all(Duration::from_secs(1)).await.unwrap();
        assert_eq!(bus.readers.receiver_count(), 0);
        assert!(bus.subscribe(&topic).await.is_err());
        publisher.publish(&topic, vec![7]).await.unwrap();
        assert!(
            timeout(Duration::from_secs(1), rx.recv())
                .await
                .unwrap()
                .is_none()
        );
        bus.close().await.unwrap();
        let mut replacement = publisher.subscribe(&topic).await.unwrap();
        let msg = timeout(Duration::from_secs(1), replacement.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.payload, [7]);
        publisher.ack(&topic, &msg.id).await.unwrap();
        publisher.close().await.unwrap();
        let _: usize = publisher
            .connection()
            .del(RedisStreamBus::stream_key(&topic))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Redis 6.2+ at localhost:6379"]
    async fn recovers_unacked_message_from_another_consumer() {
        let mut config = RedisStreamMqConfig {
            claim_idle_ms: 50,
            block_ms: 20,
            consumer_name: "first".into(),
            ..Default::default()
        };
        let first = RedisStreamBus::connect(&config).await.unwrap();
        let topic = uuid::Uuid::new_v4().to_string();
        first.publish(&topic, vec![1, 2, 3]).await.unwrap();
        let timeout = std::time::Duration::from_secs(3);
        let mut rx = first.subscribe(&topic).await.unwrap();
        let original = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        drop(rx);
        config.consumer_name = "second".into();
        let second = RedisStreamBus::connect(&config).await.unwrap();
        let mut rx = second.subscribe(&topic).await.unwrap();
        let replay = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.id, replay.id);
        assert_eq!(original.payload, replay.payload);
        second.ack(&topic, &replay.id).await.unwrap();
        drop(rx);
        let _: usize = second
            .conn
            .clone()
            .del(RedisStreamBus::stream_key(&topic))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Redis 6.2+ at RINFRA_TEST_REDIS_URL"]
    async fn stream_entries_use_the_actual_topic_and_require_a_payload() {
        let bus = RedisStreamBus::connect(&RedisStreamMqConfig {
            url: std::env::var("RINFRA_TEST_REDIS_URL").unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
        let topic = uuid::Uuid::new_v4().to_string();
        let key = RedisStreamBus::stream_key(&topic);
        let mut rx = bus.subscribe(&topic).await.unwrap();
        let mut conn = bus.connection();
        for (id, fields) in [
            (
                "1-0",
                &["topic", "another-stream", "payload", "misrouted"][..],
            ),
            (
                "2-0",
                &["topic", topic.as_str(), "data", "missing payload"][..],
            ),
            ("3-0", &["payload", "native"][..]),
        ] {
            let _: String = redis::cmd("XADD")
                .arg(&key)
                .arg(id)
                .arg(fields)
                .query_async(&mut conn)
                .await
                .unwrap();
        }
        bus.publish(&topic, vec![]).await.unwrap();
        for expected in [b"native".as_slice(), b""] {
            let msg = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(msg.topic, topic);
            assert_eq!(msg.payload, expected);
            bus.ack(&msg.topic, &msg.id).await.unwrap();
        }
        let pending: redis::streams::StreamPendingCountReply = conn
            .xpending_count(&key, &bus.config.group_name, "-", "+", 10)
            .await
            .unwrap();
        let ids: Vec<_> = pending.ids.iter().map(|entry| entry.id.as_str()).collect();
        assert_eq!(ids, ["1-0", "2-0"]);
        bus.close().await.unwrap();
        let _: usize = conn.del(key).await.unwrap();
    }

    #[test]
    fn test_stream_key_mapping() {
        assert_eq!(RedisStreamBus::stream_key("orders"), "rinfra:mq:orders");
        assert_eq!(
            RedisStreamBus::stream_key("events.user"),
            "rinfra:mq:events.user"
        );
    }
}
