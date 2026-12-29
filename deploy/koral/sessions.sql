-- Arcstream: sessionization, written entirely in Koral SQL (unified-events →
-- session-events): a session closes after 30 minutes without an event, in event time.
CREATE TABLE events (
  event_id TEXT NOT NULL, session_id TEXT, tenant_id TEXT NOT NULL, canonical_id TEXT NOT NULL,
  event_type TEXT NOT NULL, page_url TEXT, device_type TEXT, browser TEXT, country TEXT,
  event_time TEXT NOT NULL,
  event_ts TIMESTAMP(3) GENERATED ALWAYS AS (CAST(event_time AS TIMESTAMP)) STORED,
  event_ms BIGINT GENERATED ALWAYS AS (CAST(CAST(event_time AS TIMESTAMP(3)) AS BIGINT)) STORED,
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5 seconds'
) WITH ('connector' = 'kafka', 'topic' = 'unified-events', 'format' = 'json',
        'properties.bootstrap.servers' = 'kascada:9092', 'scan.startup.mode' = 'earliest-offset');

-- One row per session, written when it closes. Blank pages and metadata are ignored.
CREATE VIEW closed_sessions AS
SELECT tenant_id, session_id, SESSION(INTERVAL '30 minutes') AS window,
  FIRST_VALUE(canonical_id) AS canonical_id,
  FIRST_VALUE(event_ts) AS start_time,
  MAX(event_ts) AS end_time,
  CAST((MAX(event_ms) - FIRST_VALUE(event_ms)) / 1000 AS BIGINT) AS duration_sec,
  COUNT(*) AS event_count,
  ARRAY_AGG(page_url) FILTER (WHERE page_url <> '') AS pages,
  ARRAY_AGG(event_type) AS event_types,
  COALESCE(LAST_VALUE(device_type) FILTER (WHERE device_type <> ''), '') AS device_type,
  COALESCE(LAST_VALUE(browser) FILTER (WHERE browser <> ''), '') AS browser,
  COALESCE(LAST_VALUE(country) FILTER (WHERE country <> ''), '') AS country
FROM events WHERE session_id <> ''
GROUP BY tenant_id, session_id, window;

CREATE TABLE result (
  session_id TEXT, canonical_id TEXT, tenant_id TEXT, start_time TEXT, end_time TEXT,
  duration_sec BIGINT, event_count BIGINT, pages ARRAY<TEXT>, event_types MAP(VARCHAR, BIGINT),
  device_type TEXT, browser TEXT, country TEXT
) WITH ('connector' = 'kafka', 'topic' = 'session-events', 'format' = 'json',
        'properties.bootstrap.servers' = 'kascada:9092', 'properties.compression.type' = 'zstd');

-- Count each event type in the session, to build the event_types map.
CREATE VIEW expanded AS
SELECT * EXCEPT (event_types), unnest(event_types) AS event_type
FROM closed_sessions;

CREATE VIEW counts AS
SELECT *, COUNT(*) AS n FROM expanded GROUP BY ALL;

INSERT INTO result
SELECT session_id,canonical_id,tenant_id,
  to_char(start_time,'%Y-%m-%d %H:%M:%S%.3f') AS start_time,
  to_char(end_time,'%Y-%m-%d %H:%M:%S%.3f') AS end_time,
  duration_sec,event_count,
  array_sort(array_distinct(pages)) AS pages,
  map(ARRAY_AGG(event_type ORDER BY event_type),ARRAY_AGG(n ORDER BY event_type)) AS event_types,
  device_type,browser,country
FROM counts
GROUP BY session_id,canonical_id,tenant_id,start_time,end_time,duration_sec,event_count,pages,
  device_type,browser,country,window;
