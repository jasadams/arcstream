-- Arcstream: identity resolution, written entirely in Koral SQL.
-- Raw events → identity-capture: each event with its canonical user, kept in two
-- state tables (anonymous and signed-in bindings), merging identities on sign-in.
CREATE TABLE raw_events (
  event_id STRING NOT NULL, event_type STRING NOT NULL,
  tenant_id STRING NOT NULL, event_time STRING NOT NULL,
  anonymous_id STRING NOT NULL, user_id STRING, session_id STRING,
  page_url STRING, referrer STRING, element_id STRING, feature_name STRING,
  device_type STRING, browser STRING, os STRING, country STRING, properties STRING
) WITH ('connector' = 'kafka', 'topic' = 'raw-events', 'format' = 'json',
        'properties.bootstrap.servers' = 'kascada:9092', 'scan.startup.mode' = 'earliest-offset');

CREATE TABLE identity_capture (
  event_id STRING NOT NULL, event_type STRING NOT NULL,
  tenant_id STRING NOT NULL, event_time STRING NOT NULL,
  canonical_id STRING NOT NULL, anonymous_id STRING NOT NULL,
  user_id STRING, session_id STRING, page_url STRING, referrer STRING,
  element_id STRING, feature_name STRING, device_type STRING, browser STRING,
  os STRING, country STRING, properties STRING, merge_old STRING, user_binding STRING
) WITH ('connector' = 'kafka', 'topic' = 'identity-capture', 'format' = 'json',
        'properties.bootstrap.servers' = 'kascada:9092', 'properties.compression.type' = 'zstd');

CREATE STATE TABLE anonymous_bindings (
  tenant_id TEXT, anonymous_id TEXT, canonical_id TEXT NOT NULL,
  PRIMARY KEY (tenant_id, anonymous_id)
) PARTITION BY tenant_id;
CREATE STATE TABLE user_bindings (
  tenant_id TEXT, user_id TEXT, canonical_id TEXT NOT NULL,
  PRIMARY KEY (tenant_id, user_id)
) PARTITION BY tenant_id;

-- 1. Read each event with the ID its device already has, and its event ID as a new ID in case it needs one.
CREATE VIEW seen AS
SELECT e.*, d.canonical_id AS device_id, e.event_id AS new_id
FROM raw_events e
LEFT JOIN anonymous_bindings d
  ON d.tenant_id = e.tenant_id AND d.anonymous_id = e.anonymous_id;

-- 2. The first time a user signs in, give them their device's ID, or the new one.
CREATE VIEW signed_in AS
MERGE INTO user_bindings AS u
USING seen AS e
ON u.tenant_id = e.tenant_id AND u.user_id = e.user_id
WHEN NOT MATCHED AND e.user_id <> '' THEN
  INSERT (tenant_id, user_id, canonical_id)
  VALUES (e.tenant_id, e.user_id, COALESCE(e.device_id, e.new_id))
RETURNING source AS event, new AS user_row;

-- 3. Choose the ID: the user's, else the device's, else the new one.
CREATE VIEW resolved AS
SELECT event, event.tenant_id AS tenant_id, event.anonymous_id AS anonymous_id,
  event.device_id AS device_id, user_row.canonical_id AS user_id,
  COALESCE(user_row.canonical_id, event.device_id, event.new_id) AS canonical_id
FROM signed_in;

-- 4. Remember that ID for the device.
CREATE VIEW remembered AS
MERGE INTO anonymous_bindings AS d
USING resolved AS r
ON d.tenant_id = r.tenant_id AND d.anonymous_id = r.anonymous_id
WHEN MATCHED AND d.canonical_id <> r.canonical_id THEN
  UPDATE SET canonical_id = r.canonical_id
WHEN NOT MATCHED THEN
  INSERT (tenant_id, anonymous_id, canonical_id)
  VALUES (r.tenant_id, r.anonymous_id, r.canonical_id)
RETURNING source AS r;

-- 5. Publish the event with its ID. If the device had a different ID, record the merge.
INSERT INTO identity_capture
SELECT r.event.event_id, r.event.event_type, r.tenant_id, r.event.event_time,
  r.canonical_id, r.anonymous_id, r.event.user_id, r.event.session_id,
  r.event.page_url, r.event.referrer, r.event.element_id, r.event.feature_name,
  r.event.device_type, r.event.browser, r.event.os, r.event.country, r.event.properties,
  CASE WHEN r.device_id <> r.user_id THEN r.device_id END AS merge_old,
  r.user_id AS user_binding
FROM remembered;
