//! Kafka consumer tuning for the query API's live readers.
//!
//! The defaults preserve the values the readers started with. Environment
//! variables override them: `KAFKA_FETCH_WAIT_MAX_MS`, `KAFKA_FETCH_MIN_BYTES`,
//! `KAFKA_FETCH_MESSAGE_MAX_BYTES`, `KAFKA_QUEUED_MAX_MESSAGES_KBYTES` and
//! `KAFKA_MAX_EVENTS_PER_FLUSH`.

use rdkafka::config::ClientConfig;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamConfig {
    pub(crate) live_fetch_wait_max_ms: u64,
    pub(crate) live_fetch_min_bytes: u64,
    pub(crate) topic_feed_fetch_wait_max_ms: u64,
    pub(crate) topic_feed_fetch_min_bytes: u64,
    pub(crate) fetch_message_max_bytes: u64,
    pub(crate) queued_max_messages_kbytes: u64,
    pub(crate) max_events_per_flush: usize,
}

fn optional_positive(name: &str, raw: Option<String>) -> Result<Option<u64>, String> {
    match raw {
        None => Ok(None),
        Some(value) => {
            let parsed: u64 = value
                .parse()
                .map_err(|_| format!("{name} must be a positive whole number, got {value:?}"))?;
            if parsed == 0 {
                return Err(format!("{name} must be greater than 0"));
            }
            Ok(Some(parsed))
        }
    }
}

impl StreamConfig {
    pub(crate) fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(mut lookup: impl FnMut(&str) -> Option<String>) -> Result<Self, String> {
        let fetch_wait = optional_positive(
            "KAFKA_FETCH_WAIT_MAX_MS",
            lookup("KAFKA_FETCH_WAIT_MAX_MS"),
        )?;
        let fetch_min = optional_positive(
            "KAFKA_FETCH_MIN_BYTES",
            lookup("KAFKA_FETCH_MIN_BYTES"),
        )?;
        let fetch_message = optional_positive(
            "KAFKA_FETCH_MESSAGE_MAX_BYTES",
            lookup("KAFKA_FETCH_MESSAGE_MAX_BYTES"),
        )?
        .unwrap_or(524_288);
        let queued = optional_positive(
            "KAFKA_QUEUED_MAX_MESSAGES_KBYTES",
            lookup("KAFKA_QUEUED_MAX_MESSAGES_KBYTES"),
        )?
        .unwrap_or(4_096);
        let max_events = optional_positive(
            "KAFKA_MAX_EVENTS_PER_FLUSH",
            lookup("KAFKA_MAX_EVENTS_PER_FLUSH"),
        )?
        .unwrap_or(5);
        let max_events_per_flush = usize::try_from(max_events)
            .map_err(|_| "KAFKA_MAX_EVENTS_PER_FLUSH is too large".to_string())?;
        Ok(Self {
            live_fetch_wait_max_ms: fetch_wait.unwrap_or(500),
            live_fetch_min_bytes: fetch_min.unwrap_or(1_024),
            topic_feed_fetch_wait_max_ms: fetch_wait.unwrap_or(200),
            topic_feed_fetch_min_bytes: fetch_min.unwrap_or(1),
            fetch_message_max_bytes: fetch_message,
            queued_max_messages_kbytes: queued,
            max_events_per_flush,
        })
    }

    fn apply_common(&self, config: &mut ClientConfig) {
        config
            .set(
                "fetch.message.max.bytes",
                self.fetch_message_max_bytes.to_string(),
            )
            .set(
                "queued.max.messages.kbytes",
                self.queued_max_messages_kbytes.to_string(),
            );
    }

    pub(crate) fn apply_live_reader(&self, config: &mut ClientConfig) {
        config
            .set(
                "fetch.wait.max.ms",
                self.live_fetch_wait_max_ms.to_string(),
            )
            .set("fetch.min.bytes", self.live_fetch_min_bytes.to_string());
        self.apply_common(config);
    }

    pub(crate) fn apply_topic_feed(&self, config: &mut ClientConfig) {
        config
            .set(
                "fetch.wait.max.ms",
                self.topic_feed_fetch_wait_max_ms.to_string(),
            )
            .set(
                "fetch.min.bytes",
                self.topic_feed_fetch_min_bytes.to_string(),
            );
        self.apply_common(config);
    }
}

#[cfg(test)]
mod tests {
    use super::StreamConfig;
    use rdkafka::config::ClientConfig;

    #[test]
    fn defaults_preserve_current_reader_values() {
        let config = StreamConfig::from_lookup(|_| None).unwrap();
        assert_eq!(config.live_fetch_wait_max_ms, 500);
        assert_eq!(config.live_fetch_min_bytes, 1_024);
        assert_eq!(config.topic_feed_fetch_wait_max_ms, 200);
        assert_eq!(config.topic_feed_fetch_min_bytes, 1);
        assert_eq!(config.fetch_message_max_bytes, 524_288);
        assert_eq!(config.queued_max_messages_kbytes, 4_096);
        assert_eq!(config.max_events_per_flush, 5);

        let mut live = ClientConfig::new();
        config.apply_live_reader(&mut live);
        assert_eq!(live.get("fetch.wait.max.ms"), Some("500"));
        assert_eq!(live.get("fetch.min.bytes"), Some("1024"));
        assert_eq!(live.get("fetch.message.max.bytes"), Some("524288"));
        assert_eq!(live.get("queued.max.messages.kbytes"), Some("4096"));

        let mut feed = ClientConfig::new();
        config.apply_topic_feed(&mut feed);
        assert_eq!(feed.get("fetch.wait.max.ms"), Some("200"));
        assert_eq!(feed.get("fetch.min.bytes"), Some("1"));
        assert_eq!(feed.get("fetch.message.max.bytes"), Some("524288"));
        assert_eq!(feed.get("queued.max.messages.kbytes"), Some("4096"));
    }

    #[test]
    fn environment_values_reach_kafka_config() {
        let config = StreamConfig::from_lookup(|name| match name {
            "KAFKA_FETCH_WAIT_MAX_MS" => Some("750".into()),
            "KAFKA_FETCH_MIN_BYTES" => Some("2048".into()),
            "KAFKA_FETCH_MESSAGE_MAX_BYTES" => Some("1048576".into()),
            "KAFKA_QUEUED_MAX_MESSAGES_KBYTES" => Some("8192".into()),
            "KAFKA_MAX_EVENTS_PER_FLUSH" => Some("12".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(config.live_fetch_wait_max_ms, 750);
        assert_eq!(config.topic_feed_fetch_wait_max_ms, 750);
        assert_eq!(config.live_fetch_min_bytes, 2_048);
        assert_eq!(config.topic_feed_fetch_min_bytes, 2_048);
        assert_eq!(config.fetch_message_max_bytes, 1_048_576);
        assert_eq!(config.queued_max_messages_kbytes, 8_192);
        assert_eq!(config.max_events_per_flush, 12);

        let mut kafka = ClientConfig::new();
        config.apply_live_reader(&mut kafka);
        assert_eq!(kafka.get("fetch.wait.max.ms"), Some("750"));
        assert_eq!(kafka.get("fetch.min.bytes"), Some("2048"));
        assert_eq!(kafka.get("fetch.message.max.bytes"), Some("1048576"));
        assert_eq!(kafka.get("queued.max.messages.kbytes"), Some("8192"));
    }

    #[test]
    fn invalid_values_are_rejected() {
        assert!(StreamConfig::from_lookup(|name| {
            (name == "KAFKA_FETCH_WAIT_MAX_MS").then(|| "zero".into())
        })
        .is_err());
        assert!(StreamConfig::from_lookup(|name| {
            (name == "KAFKA_MAX_EVENTS_PER_FLUSH").then(|| "0".into())
        })
        .is_err());
    }
}
