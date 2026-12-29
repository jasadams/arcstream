//! The live update streams against librdkafka's in-process broker: a subscriber gets what is
//! written while somebody is watching, never what piled up while nobody was.

use std::time::Duration;

use query_api::streaming::{consumer, event_consumer};
use rdkafka::config::ClientConfig;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{DefaultProducerContext, FutureProducer, FutureRecord};
use tokio::sync::broadcast;
use tokio::time::{sleep, timeout};

struct Broker {
    cluster: MockCluster<'static, DefaultProducerContext>,
    producer: FutureProducer,
}

impl Broker {
    fn start(topic: &str) -> Self {
        let cluster = MockCluster::new(1).expect("in-process broker");
        cluster.create_topic(topic, 1, 1).expect("topic");
        let producer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("producer");
        Self { cluster, producer }
    }

    async fn write(&self, topic: &str, payload: &str) {
        self.producer
            .send(
                FutureRecord::<(), _>::to(topic).payload(payload),
                Duration::from_secs(5),
            )
            .await
            .expect("written");
    }
}

fn profile(id: &str) -> String {
    format!(
        r#"{{"canonical_id":"{id}","tenant_id":"t","user_id":"","first_seen":0,"last_seen":0,"total_events":1,"events_1d":1,"events_7d":1,"events_30d":1,"events_90d":1,"avg_session_duration_sec":null,"page_views":1,"clicks":0,"logins":0,"feature_uses":0,"last_page":"/","last_country":"AU","last_device":"mobile","last_browser":"Safari","top_pages":[],"top_features":[],"action":"update"}}"#
    )
}

/// Watches, stops watching while `missed` is written, watches again, and returns the name
/// of the first thing the second visit is told about.
async fn first_after_a_gap<T: Clone>(
    broker: &Broker,
    topic: &str,
    sender: &broadcast::Sender<T>,
    record: impl Fn(&str) -> String,
    name: impl Fn(T) -> String,
) -> String {
    let next = |mut receiver: broadcast::Receiver<T>, written: &'static str| {
        let (record, name) = (&record, &name);
        async move {
            // Written again and again: the reader takes a moment to get to the end.
            timeout(Duration::from_secs(30), async {
                loop {
                    broker.write(topic, &record(written)).await;
                    if let Ok(got) = timeout(Duration::from_millis(500), receiver.recv()).await {
                        return name(got.expect("the stream is open"));
                    }
                }
            })
            .await
            .expect("an update arrives")
        }
    };

    assert_eq!(next(sender.subscribe(), "watched").await, "watched");
    sleep(Duration::from_secs(2)).await;
    for _ in 0..3 {
        broker.write(topic, &record("missed")).await;
    }
    sleep(Duration::from_secs(2)).await;
    next(sender.subscribe(), "new").await
}

#[tokio::test(flavor = "multi_thread")]
async fn live_events_skip_what_was_written_while_nobody_watched() {
    let broker = Broker::start("unified-events");
    let (sender, _) = broadcast::channel(64);
    let servers = broker.cluster.bootstrap_servers();
    let running = sender.clone();
    tokio::spawn(async move {
        event_consumer::run(running, &servers, "unified-events").await
    });

    let first = first_after_a_gap(
        &broker,
        "unified-events",
        &sender,
        |id| {
            format!(
                r#"{{"event_id":"{id}","event_type":"click","tenant_id":"t","event_time":"2026-01-01 00:00:00.000","canonical_id":"c"}}"#
            )
        },
        |event| event.event_id,
    )
    .await;
    assert_eq!(first, "new");
}

#[tokio::test(flavor = "multi_thread")]
async fn profile_updates_skip_what_was_written_while_nobody_watched() {
    let broker = Broker::start("profile-updates");
    let (sender, _) = broadcast::channel(64);
    let servers = broker.cluster.bootstrap_servers();
    let running = sender.clone();
    tokio::spawn(async move {
        consumer::run(running, &servers, "profile-updates").await
    });

    let first = first_after_a_gap(
        &broker,
        "profile-updates",
        &sender,
        profile,
        |update| update.canonical_id,
    )
    .await;
    assert_eq!(first, "new");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_profile_record_that_cannot_be_decoded_does_not_end_the_updates() {
    let broker = Broker::start("profile-updates");
    let (sender, mut receiver) = broadcast::channel(64);
    let servers = broker.cluster.bootstrap_servers();
    let running = sender.clone();
    tokio::spawn(async move {
        consumer::run(running, &servers, "profile-updates").await
    });

    // Until one arrives the reader is not yet at the end of the topic.
    timeout(Duration::from_secs(30), async {
        loop {
            broker.write("profile-updates", &profile("first")).await;
            if timeout(Duration::from_millis(500), receiver.recv()).await.is_ok() {
                return;
            }
        }
    })
    .await
    .expect("an update arrives");

    broker.write("profile-updates", r#"{"canonical_id":"broken"}"#).await;
    broker.write("profile-updates", &profile("after")).await;
    timeout(Duration::from_secs(20), async {
        while receiver.recv().await.expect("the stream is open").canonical_id != "after" {}
    })
    .await
    .expect("the record after the bad one arrives");
}
