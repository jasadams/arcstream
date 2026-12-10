-- Arcstream: user profiles, written entirely in Koral SQL.
-- One row per (tenant, canonical user): lifetime and rolling counts, the latest
-- non-blank metadata, the top five pages and top three features, and the average
-- length of the user's closed sessions. Every change to a profile is published to
-- profile-updates with action 'create' the first time and 'update' after; the query
-- API's live subscriptions and FlareDB's profiles table both read it.

CREATE TABLE events (
  event_id TEXT NOT NULL, tenant_id TEXT NOT NULL, canonical_id TEXT NOT NULL,
  event_type TEXT NOT NULL, user_id TEXT, session_id TEXT, page_url TEXT,
  feature_name TEXT, device_type TEXT, browser TEXT, country TEXT,
  event_time TEXT NOT NULL,
  event_ts TIMESTAMP(3) GENERATED ALWAYS AS (CAST(event_time AS TIMESTAMP)) STORED,
  event_ms BIGINT GENERATED ALWAYS AS (CAST(date_part('epoch', CAST(event_time AS TIMESTAMP)) * 1000 AS BIGINT)) STORED,
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5 seconds'
) WITH ('connector' = 'kafka', 'topic' = 'unified-events', 'format' = 'json',
        'properties.bootstrap.servers' = 'kascada:9092', 'scan.startup.mode' = 'earliest-offset');

-- Lifetime figures, the latest non-blank metadata (by event time) and the rolling
-- day counts, kept current as days pass.
CREATE VIEW core AS
SELECT tenant_id, canonical_id,
  FIRST_VALUE(event_ms) AS first_seen,
  MAX(event_ms) AS last_seen,
  COUNT(*) AS total_events,
  COUNT(*) FILTER (WHERE event_type = 'page_view') AS page_views,
  COUNT(*) FILTER (WHERE event_type = 'click') AS clicks,
  COUNT(*) FILTER (WHERE event_type = 'login') AS logins,
  COUNT(*) FILTER (WHERE event_type = 'feature_used') AS feature_uses,
  COALESCE(LAST_VALUE(user_id) FILTER (WHERE user_id <> ''), '') AS user_id,
  COALESCE(LAST_VALUE(page_url) FILTER (WHERE page_url <> ''), '') AS last_page,
  COALESCE(LAST_VALUE(country) FILTER (WHERE country <> ''), '') AS last_country,
  COALESCE(LAST_VALUE(device_type) FILTER (WHERE device_type <> ''), '') AS last_device,
  COALESCE(LAST_VALUE(browser) FILTER (WHERE browser <> ''), '') AS last_browser,
  COUNT(*) FILTER (WHERE CAST(event_ts AS DATE) = EVENT_DATE()) AS events_1d,
  COUNT(*) FILTER (WHERE CAST(event_ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE()) AS events_7d,
  COUNT(*) FILTER (WHERE CAST(event_ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '29' DAY AND EVENT_DATE()) AS events_30d,
  COUNT(*) FILTER (WHERE CAST(event_ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '89' DAY AND EVENT_DATE()) AS events_90d
FROM events GROUP BY tenant_id, canonical_id;

-- Each user's pages and features, counted, then ranked: most used first, ties by name.
CREATE VIEW page_counts AS
SELECT tenant_id, canonical_id, page_url, COUNT(*) AS uses
FROM events WHERE page_url <> '' GROUP BY tenant_id, canonical_id, page_url;
CREATE VIEW top_pages AS
SELECT tenant_id, canonical_id,
  ARRAY_SLICE(ARRAY_AGG(page_url ORDER BY uses DESC, page_url), 1, 5) AS top_pages
FROM page_counts GROUP BY tenant_id, canonical_id;
CREATE VIEW feature_counts AS
SELECT tenant_id, canonical_id, feature_name, COUNT(*) AS uses
FROM events WHERE feature_name <> '' GROUP BY tenant_id, canonical_id, feature_name;
CREATE VIEW top_features AS
SELECT tenant_id, canonical_id,
  ARRAY_SLICE(ARRAY_AGG(feature_name ORDER BY uses DESC, feature_name), 1, 3) AS top_features
FROM feature_counts GROUP BY tenant_id, canonical_id;

-- Sessions close after 30 minutes without an event (event time); each user's average
-- closed-session length, in seconds, from the summed milliseconds.
CREATE VIEW closed_sessions AS
SELECT tenant_id, session_id, SESSION(INTERVAL '30 minutes') AS window,
  FIRST_VALUE(canonical_id) AS canonical_id,
  MAX(event_ms) - MIN(event_ms) AS duration_ms
FROM events WHERE session_id <> '' GROUP BY tenant_id, session_id, window;
CREATE VIEW session_average AS
SELECT tenant_id, canonical_id,
  CAST(SUM(duration_ms) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE) / 1000.0 AS avg_session_duration_sec
FROM closed_sessions GROUP BY tenant_id, canonical_id;

-- The whole profile: one row per user, current whenever any part of it changes.
CREATE VIEW profile_current AS
SELECT c.tenant_id, c.canonical_id, c.first_seen, c.last_seen, c.total_events,
  c.page_views, c.clicks, c.logins, c.feature_uses, c.user_id, c.last_page,
  c.last_country, c.last_device, c.last_browser,
  c.events_1d, c.events_7d, c.events_30d, c.events_90d,
  COALESCE(p.top_pages, CAST(ARRAY[] AS ARRAY<STRING>)) AS top_pages,
  COALESCE(f.top_features, CAST(ARRAY[] AS ARRAY<STRING>)) AS top_features,
  s.avg_session_duration_sec
FROM core c
LEFT JOIN top_pages p ON p.tenant_id = c.tenant_id AND p.canonical_id = c.canonical_id
LEFT JOIN top_features f ON f.tenant_id = c.tenant_id AND f.canonical_id = c.canonical_id
LEFT JOIN session_average s ON s.tenant_id = c.tenant_id AND s.canonical_id = c.canonical_id;

-- The last published scalars of each profile: MERGE tells a new profile from a
-- changed one. The lists pass through from the source row.
CREATE STATE TABLE profile_snapshot (
  tenant_id TEXT, canonical_id TEXT,
  first_seen BIGINT, last_seen BIGINT, total_events BIGINT,
  page_views BIGINT, clicks BIGINT, logins BIGINT, feature_uses BIGINT,
  user_id TEXT, last_page TEXT, last_country TEXT, last_device TEXT, last_browser TEXT,
  events_1d BIGINT, events_7d BIGINT, events_30d BIGINT, events_90d BIGINT,
  avg_session_duration_sec DOUBLE,
  PRIMARY KEY (tenant_id, canonical_id)
) PARTITION BY tenant_id;

CREATE VIEW applied AS MERGE INTO profile_snapshot AS previous
USING profile_current AS next_profile
ON previous.tenant_id = next_profile.tenant_id AND previous.canonical_id = next_profile.canonical_id
WHEN MATCHED THEN UPDATE SET
  first_seen = next_profile.first_seen, last_seen = next_profile.last_seen,
  total_events = next_profile.total_events, page_views = next_profile.page_views,
  clicks = next_profile.clicks, logins = next_profile.logins,
  feature_uses = next_profile.feature_uses, user_id = next_profile.user_id,
  last_page = next_profile.last_page, last_country = next_profile.last_country,
  last_device = next_profile.last_device, last_browser = next_profile.last_browser,
  events_1d = next_profile.events_1d, events_7d = next_profile.events_7d,
  events_30d = next_profile.events_30d, events_90d = next_profile.events_90d,
  avg_session_duration_sec = next_profile.avg_session_duration_sec
WHEN NOT MATCHED THEN INSERT (
  tenant_id, canonical_id, first_seen, last_seen, total_events, page_views, clicks,
  logins, feature_uses, user_id, last_page, last_country, last_device, last_browser,
  events_1d, events_7d, events_30d, events_90d, avg_session_duration_sec
) VALUES (
  next_profile.tenant_id, next_profile.canonical_id, next_profile.first_seen,
  next_profile.last_seen, next_profile.total_events, next_profile.page_views,
  next_profile.clicks, next_profile.logins, next_profile.feature_uses,
  next_profile.user_id, next_profile.last_page, next_profile.last_country,
  next_profile.last_device, next_profile.last_browser, next_profile.events_1d,
  next_profile.events_7d, next_profile.events_30d, next_profile.events_90d,
  next_profile.avg_session_duration_sec
)
RETURNING source AS source, old AS old, new AS new, action AS action;

CREATE TABLE profile_updates (
  tenant_id TEXT, canonical_id TEXT, first_seen BIGINT, last_seen BIGINT,
  total_events BIGINT, page_views BIGINT, clicks BIGINT, logins BIGINT,
  feature_uses BIGINT, user_id TEXT, last_page TEXT, last_country TEXT,
  last_device TEXT, last_browser TEXT, events_1d BIGINT, events_7d BIGINT,
  events_30d BIGINT, events_90d BIGINT, top_pages ARRAY<TEXT>, top_features ARRAY<TEXT>,
  avg_session_duration_sec DOUBLE, action TEXT
) WITH ('connector' = 'kafka', 'topic' = 'profile-updates', 'format' = 'json',
        'properties.bootstrap.servers' = 'kascada:9092');

INSERT INTO profile_updates
SELECT a.source.tenant_id, a.source.canonical_id, a.source.first_seen, a.source.last_seen,
  a.source.total_events, a.source.page_views, a.source.clicks, a.source.logins,
  a.source.feature_uses, a.source.user_id, a.source.last_page, a.source.last_country,
  a.source.last_device, a.source.last_browser, a.source.events_1d, a.source.events_7d,
  a.source.events_30d, a.source.events_90d, a.source.top_pages, a.source.top_features,
  a.source.avg_session_duration_sec,
  CASE a.action WHEN 'insert' THEN 'create' ELSE 'update' END
FROM applied a;
