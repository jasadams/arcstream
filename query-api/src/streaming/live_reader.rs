//! The reader behind a live update stream. It exists only while somebody is subscribed and
//! starts at the end of the topic, as the topic feed's readers do: no consumer group to fall
//! out of, and nothing left over from before to deliver late.

use std::sync::Arc;
use std::time::Duration;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::StreamConsumer;
use tokio::sync::broadcast;

use super::topic_feed::assign_at_end;

/// How often to look for a first subscriber.
const SUBSCRIBER_CHECK: Duration = Duration::from_millis(100);
const RETRY: Duration = Duration::from_secs(1);

/// Waits for a subscriber and returns a consumer at the end of `topic`.
pub(super) async fn when_subscribed<T>(
    sender: &broadcast::Sender<T>,
    brokers: &str,
    topic: &str,
) -> StreamConsumer {
    loop {
        while sender.receiver_count() == 0 {
            tokio::time::sleep(SUBSCRIBER_CHECK).await;
        }
        let stream_config = crate::streaming::config::StreamConfig::from_env()
            .expect("query API environment is validated at startup");
        let mut kafka = ClientConfig::new();
        kafka
            .set("bootstrap.servers", brokers)
            // Required by the client; the group is never joined and nothing is committed.
            .set("group.id", "query-api-live")
            .set("auto.offset.reset", "latest")
            .set("enable.auto.commit", "false")
            .set("allow.auto.create.topics", "false")
            .set("isolation.level", "read_committed");
        stream_config.apply_live_reader(&mut kafka);
        let consumer: Arc<StreamConsumer> = Arc::new(
            kafka
                .create()
                .expect("failed to create Kafka consumer"),
        );
        while sender.receiver_count() > 0 {
            let asking = Arc::clone(&consumer);
            let name = topic.to_owned();
            // The metadata and offset calls block their thread.
            match tokio::task::spawn_blocking(move || assign_at_end(&asking, &name, 0)).await {
                Ok(Ok(_)) => {
                    return Arc::into_inner(consumer).expect("the assignment has finished");
                }
                Ok(Err(error)) => eprintln!("Live updates from {topic} are waiting: {error}"),
                Err(error) => eprintln!("Live updates from {topic} are waiting: {error}"),
            }
            tokio::time::sleep(RETRY).await;
        }
    }
}
