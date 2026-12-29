use std::sync::Arc;

use async_graphql::{Context, Subscription};
use futures_util::Stream;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

use crate::streaming::topic_feed::{Topic, TopicFeeds, TopicRecord};
use crate::streaming::types::{LiveEventMessage, ProfileUpdateMessage};

pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    async fn profile_updates(
        &self,
        ctx: &Context<'_>,
        tenant_id: Option<String>,
    ) -> impl Stream<Item = ProfileUpdateMessage> {
        let sender = ctx
            .data::<broadcast::Sender<ProfileUpdateMessage>>()
            .expect("broadcast sender not in context");

        BroadcastStream::new(sender.subscribe()).filter_map(move |result| match result {
            Ok(msg) => {
                if let Some(ref tid) = tenant_id {
                    if &msg.tenant_id != tid {
                        return None;
                    }
                }
                Some(msg)
            }
            _ => None,
        })
    }

    async fn profile_update(
        &self,
        ctx: &Context<'_>,
        tenant_id: String,
        canonical_id: String,
    ) -> impl Stream<Item = ProfileUpdateMessage> {
        let sender = ctx
            .data::<broadcast::Sender<ProfileUpdateMessage>>()
            .expect("broadcast sender not in context");

        BroadcastStream::new(sender.subscribe()).filter_map(move |result| match result {
            Ok(msg)
                if msg.tenant_id == tenant_id && msg.canonical_id == canonical_id =>
            {
                Some(msg)
            }
            _ => None,
        })
    }

    /// A sample of a pipeline topic: its most recent records, oldest first, then at most
    /// one new record a second.
    async fn topic_records(
        &self,
        ctx: &Context<'_>,
        topic: Topic,
    ) -> impl Stream<Item = TopicRecord> {
        let feeds = ctx
            .data::<Arc<TopicFeeds>>()
            .expect("topic feeds not in context");
        let (recent, new) = feeds.watch(topic);
        // A viewer too slow to keep up misses records, which a sample may.
        tokio_stream::iter(recent).chain(BroadcastStream::new(new).filter_map(Result::ok))
    }

    async fn live_events(
        &self,
        ctx: &Context<'_>,
        tenant_id: Option<String>,
    ) -> impl Stream<Item = LiveEventMessage> {
        let sender = ctx
            .data::<broadcast::Sender<LiveEventMessage>>()
            .expect("event broadcast sender not in context");

        BroadcastStream::new(sender.subscribe()).filter_map(move |result| match result {
            Ok(msg) => {
                if let Some(ref tid) = tenant_id {
                    if &msg.tenant_id != tid {
                        return None;
                    }
                }
                Some(msg)
            }
            _ => None,
        })
    }
}
