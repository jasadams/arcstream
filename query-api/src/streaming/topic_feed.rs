//! A sample of the records on each pipeline topic, for the architecture page.
//!
//! One reader per topic serves every viewer. It exists only while somebody is watching,
//! starts at the end of the topic (the last [`RECENT_RECORDS`], then whatever arrives) and
//! never joins a consumer group or commits, so it never resumes from an old position.
//! New records are passed on at most once per [`SAMPLE_INTERVAL`]; the ones in between are
//! dropped, not queued.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_graphql::{Enum, SimpleObject};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset, TopicPartitionList};
use tokio::sync::broadcast;
use tokio::time::Instant;

/// The most one viewer is sent: one new record per topic in this time.
pub const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
/// How many records a viewer gets on opening.
pub const RECENT_RECORDS: usize = 6;

/// How long a metadata or offset request may take, and the pause before trying again.
const BROKER_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(1);
/// How often a reader looks for whether anybody is still watching.
const WATCH_CHECK: Duration = Duration::from_millis(500);

#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Topic {
    RawEvents,
    IdentityCapture,
    UnifiedEvents,
    IdentityMerges,
    SessionEvents,
    ProfileUpdates,
}

impl Topic {
    pub const ALL: [Topic; 6] = [
        Topic::RawEvents,
        Topic::IdentityCapture,
        Topic::UnifiedEvents,
        Topic::IdentityMerges,
        Topic::SessionEvents,
        Topic::ProfileUpdates,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Topic::RawEvents => "raw-events",
            Topic::IdentityCapture => "identity-capture",
            Topic::UnifiedEvents => "unified-events",
            Topic::IdentityMerges => "identity-merges",
            Topic::SessionEvents => "session-events",
            Topic::ProfileUpdates => "profile-updates",
        }
    }
}

#[derive(SimpleObject, Clone, Debug, PartialEq, Eq)]
pub struct TopicRecord {
    /// The record as it is on the topic.
    pub json: String,
    /// When it was written to the topic, UTC.
    pub time: String,
    /// Whether it was already on the topic when this viewer started watching.
    pub backlog: bool,
}

/// A running reader: who is listening and what it has sent lately.
struct Watched {
    sender: broadcast::Sender<TopicRecord>,
    recent: VecDeque<TopicRecord>,
}

type Slot = Arc<Mutex<Option<Watched>>>;

pub struct TopicFeeds {
    brokers: String,
    slots: [Slot; 6],
}

impl TopicFeeds {
    pub fn new(brokers: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            slots: Default::default(),
        }
    }

    /// The recent records of `topic`, oldest first, and the ones that follow them.
    /// The first viewer of a topic starts its reader.
    pub fn watch(&self, topic: Topic) -> (Vec<TopicRecord>, broadcast::Receiver<TopicRecord>) {
        let slot = &self.slots[topic as usize];
        let mut watched = slot.lock().expect("no panic while the feed is locked");
        if let Some(running) = watched.as_ref() {
            let recent = running.recent.iter().cloned();
            let recent = recent.map(|record| TopicRecord { backlog: true, ..record }).collect();
            return (recent, running.sender.subscribe());
        }
        // Room for a whole opening batch and some seconds of a slow viewer.
        let (sender, receiver) = broadcast::channel(RECENT_RECORDS * 2);
        *watched = Some(Watched {
            sender,
            recent: VecDeque::with_capacity(RECENT_RECORDS),
        });
        tokio::spawn(read(self.brokers.clone(), topic, Arc::clone(slot)));
        (Vec::new(), receiver)
    }
}

/// Ends the reader if nobody is listening. Checked and ended under one lock, so a viewer
/// arriving at the same moment either keeps this reader or starts a new one.
fn unwatched(slot: &Slot) -> bool {
    let mut watched = slot.lock().expect("no panic while the feed is locked");
    if watched.as_ref().is_some_and(|w| w.sender.receiver_count() > 0) {
        return false;
    }
    *watched = None;
    true
}

fn publish(slot: &Slot, record: TopicRecord) {
    let mut watched = slot.lock().expect("no panic while the feed is locked");
    if let Some(watched) = watched.as_mut() {
        if watched.recent.len() == RECENT_RECORDS {
            watched.recent.pop_front();
        }
        watched.recent.push_back(record.clone());
        // No listener is not an error: `unwatched` ends the reader.
        let _ = watched.sender.send(record);
    }
}

fn record_of(message: &BorrowedMessage<'_>, ends: &[i64]) -> Option<TopicRecord> {
    let json = std::str::from_utf8(message.payload()?).ok()?.to_owned();
    let time = message
        .timestamp()
        .to_millis()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .unwrap_or_default();
    let backlog = ends
        .get(message.partition() as usize)
        .is_some_and(|end| message.offset() < *end);
    Some(TopicRecord { json, time, backlog })
}

/// Puts `consumer` on the last `recent` records of `topic`, shared over its partitions, and
/// returns for each partition the offset where new records begin.
pub(super) fn assign_at_end(
    consumer: &StreamConsumer,
    topic: &str,
    recent: usize,
) -> Result<Vec<i64>, String> {
    let metadata = consumer
        .fetch_metadata(Some(topic), BROKER_TIMEOUT)
        .map_err(|e| e.to_string())?;
    let partitions = metadata
        .topics()
        .first()
        .map(|t| t.partitions().len())
        .unwrap_or(0);
    if partitions == 0 {
        return Err("the topic does not exist yet".into());
    }
    let each = recent.div_ceil(partitions) as i64;
    let mut assignment = TopicPartitionList::new();
    let mut ends = Vec::with_capacity(partitions);
    for partition in 0..partitions as i32 {
        let (low, high) = consumer
            .fetch_watermarks(topic, partition, BROKER_TIMEOUT)
            .map_err(|e| e.to_string())?;
        assignment
            .add_partition_offset(topic, partition, Offset::Offset(low.max(high - each)))
            .map_err(|e| e.to_string())?;
        ends.push(high);
    }
    consumer.assign(&assignment).map_err(|e| e.to_string())?;
    Ok(ends)
}

async fn read(brokers: String, topic: Topic, slot: Slot) {
    let name = topic.name();
    let stream_config = match crate::streaming::config::StreamConfig::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Topic feed for {name} could not start: invalid configuration: {error}");
            *slot.lock().expect("no panic while the feed is locked") = None;
            return;
        }
    };
    let mut kafka = ClientConfig::new();
    kafka
        .set("bootstrap.servers", &brokers)
        // Required by the client; the group is never joined and nothing is committed.
        .set("group.id", "query-api-topic-feed")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "latest")
        .set("allow.auto.create.topics", "false");
    stream_config.apply_topic_feed(&mut kafka);
    let consumer: StreamConsumer = match kafka.create() {
        Ok(consumer) => consumer,
        Err(error) => {
            eprintln!("Topic feed for {name} could not start: {error}");
            // Dropping the sender ends every viewer's stream.
            *slot.lock().expect("no panic while the feed is locked") = None;
            return;
        }
    };
    let consumer = Arc::new(consumer);

    let ends = loop {
        let asking = Arc::clone(&consumer);
        // The metadata and offset calls block their thread.
        match tokio::task::spawn_blocking(move || assign_at_end(&asking, name, RECENT_RECORDS)).await {
            Ok(Ok(ends)) => break ends,
            Ok(Err(error)) => eprintln!("Topic feed for {name} is waiting: {error}"),
            Err(error) => eprintln!("Topic feed for {name} is waiting: {error}"),
        }
        if unwatched(&slot) {
            return;
        }
        tokio::time::sleep(RETRY).await;
    };

    // The newest record not yet sent. A later one replaces it.
    let mut waiting = None;
    let mut next_send = Instant::now();
    let mut watch_check = tokio::time::interval(WATCH_CHECK);
    loop {
        tokio::select! {
            message = consumer.recv() => match message {
                Ok(message) => {
                    let Some(record) = record_of(&message, &ends) else { continue };
                    if record.backlog {
                        publish(&slot, record);
                    } else {
                        waiting = Some(record);
                    }
                }
                Err(error) => {
                    eprintln!("Topic feed for {name}: {error}");
                    tokio::time::sleep(RETRY).await;
                }
            },
            _ = tokio::time::sleep_until(next_send), if waiting.is_some() => {
                if let Some(record) = waiting.take() {
                    publish(&slot, record);
                    next_send = Instant::now() + SAMPLE_INTERVAL;
                }
            }
            _ = watch_check.tick() => {
                if unwatched(&slot) {
                    return;
                }
            }
        }
    }
}
