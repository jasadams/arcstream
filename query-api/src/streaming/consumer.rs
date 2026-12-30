use rdkafka::Message;
use std::collections::HashMap;
use tokio::sync::broadcast;
use futures_util::StreamExt;

use super::types::ProfileUpdateMessage;

const FLUSH_INTERVAL_MS: u64 = 100;

pub async fn run(
    sender: broadcast::Sender<ProfileUpdateMessage>,
    brokers: &str,
    topic: &str,
) {
    eprintln!("Profile update consumer started on topic: {topic}");
    let stream_config = match super::config::StreamConfig::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Invalid query API configuration: {error}");
            return;
        }
    };

    loop {
        let consumer =
            super::live_reader::when_subscribed(&sender, brokers, topic, &stream_config).await;
        let mut stream = consumer.stream();
        let mut pending: HashMap<(String, String), ProfileUpdateMessage> = HashMap::new();
        let mut last_flush = tokio::time::Instant::now();

        while sender.receiver_count() > 0 {
            match tokio::time::timeout(
                std::time::Duration::from_millis(FLUSH_INTERVAL_MS),
                stream.next(),
            ).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(payload) = msg.payload() {
                        match super::profile_decode::decode(payload) {
                            Ok(Some(update)) => {
                                pending.insert((update.tenant_id.clone(), update.canonical_id.clone()), update);
                            }
                            Ok(None) => {}
                            Err(error) => {
                                eprintln!("Profile record skipped at {}:{}:{}: {error}",
                                    msg.topic(), msg.partition(), msg.offset());
                            }
                        }
                    }

                    if last_flush.elapsed().as_millis() >= FLUSH_INTERVAL_MS as u128 {
                        for (_, update) in pending.drain() {
                            let _ = sender.send(update);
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
                    for (_, update) in pending.drain() {
                        let _ = sender.send(update);
                    }
                    last_flush = tokio::time::Instant::now();
                }
            }
        }
    }
}
