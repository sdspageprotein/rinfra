use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use tokio::sync::{Notify, mpsc};
use tracing::debug;

use rinfra_core::config::MemoryMqConfig;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::mq::{Message, MessageBus, MessageReceiver};

#[derive(Default)]
struct Subscribers {
    senders: Vec<mpsc::Sender<Message>>,
    next: usize,
}

pub struct InMemoryBus {
    topics: Mutex<Option<HashMap<String, Subscribers>>>,
    stopped: Notify,
    capacity: usize,
}

impl InMemoryBus {
    pub fn new(config: &MemoryMqConfig) -> Self {
        Self {
            topics: Mutex::new(Some(HashMap::new())),
            stopped: Notify::new(),
            capacity: config.channel_capacity,
        }
    }

    pub(crate) fn stop(&self) {
        // Drop the senders so receivers can drain already accepted messages.
        self.topics.lock().unwrap().take();
        self.stopped.notify_waiters();
    }

    async fn do_publish(&self, msg: Message) -> Result<(), AppError> {
        let closed = || AppError::new(ErrorCode::MqPublishFailed, "memory bus closed");
        // Register before inspecting the map so a stop cannot be missed.
        let stopped = self.stopped.notified();
        // Reserve a round-robin turn under the lock. Only the chosen queue
        // should apply backpressure while waiting for space.
        let sender = {
            let mut guard = self.topics.lock().unwrap();
            let topics = guard.as_mut().ok_or_else(closed)?;
            let Some(topic) = topics.get_mut(&msg.topic) else {
                debug!(topic = %msg.topic, "no subscribers for topic, message dropped");
                return Ok(());
            };
            topic.senders.retain(|s| !s.is_closed());
            if topic.senders.is_empty() {
                topics.remove(&msg.topic);
                return Ok(());
            }
            let index = topic.next % topic.senders.len();
            topic.next = (index + 1) % topic.senders.len();
            topic.senders[index].clone()
        };
        tokio::select! {
            biased;
            _ = stopped => Err(closed()),
            result = sender.send(msg) => result.map_err(|e| {
                AppError::new(ErrorCode::MqPublishFailed, format!("failed to send message: {e}"))
            })
        }
    }
}

#[async_trait]
impl MessageBus for InMemoryBus {
    async fn publish(&self, topic: &str, payload: Vec<u8>) -> Result<(), AppError> {
        let result = self.do_publish(Message::new(topic, payload)).await;
        if result.is_ok() {
            metrics::counter!("mq_messages_published_total", "backend" => "memory", "topic" => topic.to_string())
                .increment(1);
        }
        result
    }

    async fn publish_with_headers(
        &self,
        topic: &str,
        payload: Vec<u8>,
        headers: std::collections::HashMap<String, String>,
    ) -> Result<(), AppError> {
        self.do_publish(Message::with_headers(topic, payload, headers))
            .await
    }

    async fn subscribe(&self, topic: &str) -> Result<MessageReceiver, AppError> {
        let (tx, rx) = mpsc::channel(self.capacity);
        self.topics
            .lock()
            .unwrap()
            .as_mut()
            .ok_or_else(|| AppError::new(ErrorCode::MqSubscribeFailed, "memory bus closed"))?
            .entry(topic.to_string())
            .or_default()
            .senders
            .push(tx);
        debug!(topic = topic, "new subscriber added");
        Ok(MessageReceiver::new(Box::new(
            super::MpscMessageReceiver::new(rx),
        )))
    }

    async fn close(&self) -> Result<(), AppError> {
        self.stop();
        Ok(())
    }

    async fn health_check(&self) -> Result<bool, AppError> {
        Ok(self.topics.lock().unwrap().is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> MemoryMqConfig {
        MemoryMqConfig {
            channel_capacity: 16,
        }
    }

    #[tokio::test]
    async fn test_publish_subscribe_single() {
        let bus = InMemoryBus::new(&test_config());
        let mut rx = bus.subscribe("topic1").await.unwrap();
        bus.publish("topic1", b"hello".to_vec()).await.unwrap();
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.topic, "topic1");
        assert_eq!(msg.payload, b"hello");
        assert!(msg.headers.is_empty());
    }

    #[tokio::test]
    async fn test_publish_with_headers_preserved() {
        let bus = InMemoryBus::new(&test_config());
        let mut rx = bus.subscribe("t").await.unwrap();
        let mut h = HashMap::new();
        h.insert("key".to_string(), "val".to_string());
        bus.publish_with_headers("t", b"data".to_vec(), h)
            .await
            .unwrap();
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.headers.get("key").unwrap(), "val");
    }

    #[tokio::test]
    async fn test_publish_no_subscribers_ok() {
        let bus = InMemoryBus::new(&test_config());
        let result = bus.publish("empty-topic", b"data".to_vec()).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_round_robin_distribution() {
        let bus = InMemoryBus::new(&test_config());
        let mut rx1 = bus.subscribe("rr").await.unwrap();
        let mut rx2 = bus.subscribe("rr").await.unwrap();

        bus.publish("rr", b"msg1".to_vec()).await.unwrap();
        bus.publish("rr", b"msg2".to_vec()).await.unwrap();

        let m1 = rx1.recv().await.unwrap();
        let m2 = rx2.recv().await.unwrap();
        assert_eq!(m1.payload, b"msg1");
        assert_eq!(m2.payload, b"msg2");
    }

    #[tokio::test]
    async fn test_message_order_preserved() {
        let bus = InMemoryBus::new(&test_config());
        let mut rx = bus.subscribe("order").await.unwrap();

        bus.publish("order", b"first".to_vec()).await.unwrap();
        bus.publish("order", b"second".to_vec()).await.unwrap();
        bus.publish("order", b"third".to_vec()).await.unwrap();

        let m1 = rx.recv().await.unwrap();
        let m2 = rx.recv().await.unwrap();
        let m3 = rx.recv().await.unwrap();
        assert_eq!(m1.payload, b"first");
        assert_eq!(m2.payload, b"second");
        assert_eq!(m3.payload, b"third");
    }

    #[tokio::test]
    async fn full_queue_does_not_block_other_topics_or_subscriptions() {
        let bus = InMemoryBus::new(&MemoryMqConfig {
            channel_capacity: 1,
        });
        let mut slow = bus.subscribe("slow").await.unwrap();
        bus.publish("slow", vec![1]).await.unwrap();
        let blocked = bus.publish("slow", vec![2]);
        tokio::pin!(blocked);
        assert!(futures_util::poll!(&mut blocked).is_pending());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let mut fast = bus.subscribe("fast").await.unwrap();
            bus.publish("fast", vec![3]).await.unwrap();
            assert_eq!(fast.recv().await.unwrap().payload, [3]);
            assert_eq!(slow.recv().await.unwrap().payload, [1]);
            blocked.await.unwrap();
            assert_eq!(slow.recv().await.unwrap().payload, [2]);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn stopping_the_host_wakes_memory_receivers_and_blocked_publishers() {
        let mut config = rinfra_core::RinfraConfig::default();
        config.plugins.mq.backend = rinfra_core::config::MqBackend::Memory;
        config.plugins.mq.memory.channel_capacity = 1;
        let mut host = crate::Infrastructure::builder()
            .config(config)
            .build()
            .await
            .unwrap();
        let state = host.state();
        let bus = state.message_bus().unwrap();
        let mut idle = bus.subscribe("idle").await.unwrap();
        let mut busy = bus.subscribe("busy").await.unwrap();
        bus.publish("busy", vec![1]).await.unwrap();
        let send = bus.publish("busy", vec![2]);
        tokio::pin!(send);
        assert!(futures_util::poll!(&mut send).is_pending());
        host.stop_accepting();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            assert!(idle.recv().await.is_none());
            assert!(send.await.is_err());
            assert_eq!(busy.recv().await.unwrap().payload, [1]);
            assert!(busy.recv().await.is_none());
        })
        .await
        .unwrap();
        assert!(bus.subscribe("late").await.is_err());
        assert!(!bus.health_check().await.unwrap());
        host.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_independent_topics() {
        let bus = InMemoryBus::new(&test_config());
        let mut rx_a = bus.subscribe("topicA").await.unwrap();
        let mut rx_b = bus.subscribe("topicB").await.unwrap();

        bus.publish("topicA", b"a-msg".to_vec()).await.unwrap();
        bus.publish("topicB", b"b-msg".to_vec()).await.unwrap();

        let ma = rx_a.recv().await.unwrap();
        let mb = rx_b.recv().await.unwrap();
        assert_eq!(ma.payload, b"a-msg");
        assert_eq!(mb.payload, b"b-msg");
    }

    #[tokio::test]
    async fn test_health_check_returns_true() {
        let bus = InMemoryBus::new(&test_config());
        assert!(bus.health_check().await.unwrap());
    }

    #[tokio::test]
    async fn test_ack_is_noop() {
        let bus = InMemoryBus::new(&test_config());
        bus.ack("topic", "msg-id").await.unwrap();
    }

    #[tokio::test]
    async fn close_is_idempotent_and_rejects_publications() {
        let bus = InMemoryBus::new(&test_config());
        bus.close().await.unwrap();
        bus.close().await.unwrap();
        assert!(bus.publish("closed", vec![1]).await.is_err());
    }
}
