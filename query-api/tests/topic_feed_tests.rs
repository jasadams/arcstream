//! The topic feed against librdkafka's in-process broker, over the real Kafka protocol.

use std::time::Duration;

use async_graphql::{EmptyMutation, Request, Schema};
use futures_util::StreamExt;
use query_api::schema::subscription::SubscriptionRoot;
use query_api::schema::QueryRoot;
use query_api::streaming::topic_feed::{Topic, TopicFeeds, TopicRecord, RECENT_RECORDS};
use rdkafka::config::ClientConfig;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{DefaultProducerContext, FutureProducer, FutureRecord};
use std::sync::Arc;
use tokio::sync::broadcast::Receiver;
use tokio::time::{sleep, timeout};

struct Broker {
    cluster: MockCluster<'static, DefaultProducerContext>,
    producer: FutureProducer,
}

impl Broker {
    fn start() -> Self {
        let cluster = MockCluster::new(1).expect("in-process broker");
        for topic in Topic::ALL {
            cluster.create_topic(topic.name(), 1, 1).expect("topic");
        }
        let producer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("producer");
        Self { cluster, producer }
    }

    fn feeds(&self) -> TopicFeeds {
        TopicFeeds::new(self.cluster.bootstrap_servers())
    }

    async fn write(&self, topic: Topic, numbers: impl IntoIterator<Item = u32>) {
        for number in numbers {
            let payload = number.to_string();
            self.producer
                .send(
                    FutureRecord::<(), _>::to(topic.name()).payload(&payload),
                    Duration::from_secs(5),
                )
                .await
                .expect("written");
        }
    }
}

async fn receive(receiver: &mut Receiver<TopicRecord>) -> TopicRecord {
    timeout(Duration::from_secs(20), receiver.recv())
        .await
        .expect("a record arrives")
        .expect("the feed is open")
}

async fn next(receiver: &mut Receiver<TopicRecord>) -> u32 {
    receive(receiver).await.json.parse().expect("the record as written")
}

async fn take(receiver: &mut Receiver<TopicRecord>, count: usize) -> Vec<u32> {
    let mut numbers = Vec::new();
    for _ in 0..count {
        numbers.push(next(receiver).await);
    }
    numbers
}

async fn nothing_more(receiver: &mut Receiver<TopicRecord>) {
    let extra = timeout(Duration::from_millis(1500), receiver.recv()).await;
    assert!(extra.is_err(), "unexpected {extra:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_viewer_gets_the_recent_records_and_then_new_ones() {
    let broker = Broker::start();
    broker.write(Topic::RawEvents, 1..=50).await;

    let (recent, mut live) = broker.feeds().watch(Topic::RawEvents);
    assert!(recent.is_empty(), "the reader has only just started");
    let first = 50 - RECENT_RECORDS as u32 + 1;
    for number in first..=50 {
        let record = receive(&mut live).await;
        assert_eq!((record.json, record.backlog), (number.to_string(), true));
    }
    nothing_more(&mut live).await;

    broker.write(Topic::RawEvents, [51]).await;
    let record = receive(&mut live).await;
    assert_eq!((record.json.as_str(), record.backlog), ("51", false));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_topic_shows_the_few_records_it_has() {
    let broker = Broker::start();
    broker.write(Topic::IdentityMerges, [1, 2]).await;

    let (_, mut live) = broker.feeds().watch(Topic::IdentityMerges);
    assert_eq!(take(&mut live, 2).await, [1, 2]);
    nothing_more(&mut live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn viewers_share_one_reader_which_stops_with_the_last_of_them() {
    let broker = Broker::start();
    let feeds = broker.feeds();
    broker.write(Topic::SessionEvents, [1, 2, 3]).await;

    let (_, mut first) = feeds.watch(Topic::SessionEvents);
    assert_eq!(take(&mut first, 3).await, [1, 2, 3]);
    let (recent, mut second) = feeds.watch(Topic::SessionEvents);
    assert!(recent.iter().all(|r| r.backlog), "old news to a new viewer");
    let recent: Vec<&str> = recent.iter().map(|r| r.json.as_str()).collect();
    assert_eq!(recent, ["1", "2", "3"], "from the running reader, not read again");

    broker.write(Topic::SessionEvents, [4]).await;
    assert_eq!(next(&mut first).await, 4);
    assert_eq!(next(&mut second).await, 4);
    // A second reader would send it again.
    nothing_more(&mut first).await;

    drop(first);
    drop(second);
    // The reader looks for viewers twice a second.
    sleep(Duration::from_secs(2)).await;

    // It starts again at the end, not where it left off.
    broker.write(Topic::SessionEvents, 5..=100).await;
    let (recent, mut again) = feeds.watch(Topic::SessionEvents);
    assert!(recent.is_empty(), "the reader stopped with its last viewer");
    assert_eq!(next(&mut again).await, 100 - RECENT_RECORDS as u32 + 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fast_topic_is_held_to_one_new_record_a_second() {
    let broker = Broker::start();
    broker.write(Topic::UnifiedEvents, [0]).await;
    let (_, mut live) = broker.feeds().watch(Topic::UnifiedEvents);
    assert_eq!(next(&mut live).await, 0);

    // 200 records over about three seconds.
    let started = tokio::time::Instant::now();
    let writing = async {
        for number in 1..=200 {
            broker.write(Topic::UnifiedEvents, [number]).await;
            sleep(Duration::from_millis(15)).await;
        }
    };
    let reading = async {
        let mut seen = Vec::new();
        while seen.last().map(|(number, _)| *number) != Some(200) {
            seen.push((next(&mut live).await, started.elapsed()));
        }
        seen
    };
    let (_, seen) = tokio::join!(writing, reading);

    let allowed = seen.last().unwrap().1.as_secs() as usize + 1;
    assert!(seen.len() <= allowed, "{} records in {:?}", seen.len(), seen.last().unwrap().1);
    assert!(seen.len() >= 3, "still moving: {seen:?}");
    assert!(seen.windows(2).all(|pair| pair[0].0 < pair[1].0), "{seen:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_topic_loses_nothing() {
    let broker = Broker::start();
    broker.write(Topic::ProfileUpdates, [0]).await;
    let (_, mut live) = broker.feeds().watch(Topic::ProfileUpdates);
    assert_eq!(next(&mut live).await, 0);

    for number in 1..=4 {
        sleep(Duration::from_millis(1200)).await;
        broker.write(Topic::ProfileUpdates, [number]).await;
        assert_eq!(next(&mut live).await, number);
    }
}

/// Koral compresses what it writes with zstd, so the reader must be able to open it.
#[tokio::test(flavor = "multi_thread")]
async fn a_zstd_compressed_record_is_read() {
    let broker = Broker::start();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", broker.cluster.bootstrap_servers())
        .set("compression.type", "zstd")
        .create()
        .expect("a zstd producer");
    // Long and repetitive: a batch that would not shrink is sent uncompressed.
    let payload = format!(r#"{{"page_url":"{}"}}"#, "/pricing".repeat(500));
    producer
        .send(
            FutureRecord::<(), _>::to(Topic::UnifiedEvents.name()).payload(&payload),
            Duration::from_secs(5),
        )
        .await
        .expect("written");

    let (_, mut live) = broker.feeds().watch(Topic::UnifiedEvents);
    assert_eq!(receive(&mut live).await.json, payload);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_subscription_takes_exactly_the_six_topics() {
    let broker = Broker::start();
    broker.write(Topic::IdentityCapture, [7]).await;
    let schema = Schema::build(QueryRoot::default(), EmptyMutation, SubscriptionRoot)
        .data(Arc::new(broker.feeds()))
        .finish();

    let listed = schema
        .execute(Request::new(r#"{ __type(name: "Topic") { enumValues { name } } }"#))
        .await
        .data
        .into_json()
        .unwrap();
    let names: Vec<String> = listed["__type"]["enumValues"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["name"].as_str().unwrap().to_ascii_lowercase().replace('_', "-"))
        .collect();
    assert_eq!(names, Topic::ALL.map(Topic::name));

    let mut stream =
        schema.execute_stream("subscription { topicRecords(topic: IDENTITY_CAPTURE) { json time } }");
    let response = timeout(Duration::from_secs(20), stream.next())
        .await
        .expect("a record arrives")
        .unwrap();
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data["topicRecords"]["json"], "7");
    assert_eq!(data["topicRecords"]["time"].as_str().unwrap().len(), 23);

    let free_text = schema
        .execute_stream(r#"subscription { topicRecords(topic: "__consumer_offsets") { json } }"#)
        .next()
        .await
        .unwrap();
    assert!(!free_text.errors.is_empty(), "only the listed topics");
}
