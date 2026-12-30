use rdkafka::Message;
use std::collections::VecDeque;
use tokio::sync::broadcast;
use futures_util::StreamExt;

use super::types::LiveEventMessage;

const FLUSH_INTERVAL_MS: u64 = 100;

pub async fn run(
    sender: broadcast::Sender<LiveEventMessage>,
    brokers: &str,
    topic: &str,
) {
    eprintln!("Event stream consumer started on topic: {topic}");
    let stream_config = match crate::streaming::config::StreamConfig::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Invalid query API configuration: {error}");
            return;
        }
    };
    let max_events_per_flush = stream_config.max_events_per_flush;

    loop {
        let consumer =
            super::live_reader::when_subscribed(&sender, brokers, topic, &stream_config).await;
        let mut stream = consumer.stream();
        let mut pending: VecDeque<LiveEventMessage> = VecDeque::new();
        let mut last_flush = tokio::time::Instant::now();

        while sender.receiver_count() > 0 {
            match tokio::time::timeout(
                std::time::Duration::from_millis(FLUSH_INTERVAL_MS),
                stream.next(),
            ).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(payload) = msg.payload() {
                        if let Ok(event) = serde_json::from_slice::<LiveEventMessage>(payload) {
                            if pending.len() < max_events_per_flush {
                                pending.push_back(event);
                            }
                        }
                    }

                    if last_flush.elapsed().as_millis() >= FLUSH_INTERVAL_MS as u128 {
                        for event in pending.drain(..) {
                            let _ = sender.send(event);
                        }
                        last_flush = tokio::time::Instant::now();
                        tokio::task::yield_now().await;
                    }
                }
                Ok(Some(Err(e))) => {
                    eprintln!("Kafka consumer error: {e}");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                Ok(None) => return,
                Err(_) => {
                    for event in pending.drain(..) {
                        let _ = sender.send(event);
                    }
                    last_flush = tokio::time::Instant::now();
                }
            }
        }
    }
}
