-- Serving and measurement tables. `wikistream init` runs this file; ${...} placeholders are
-- filled from the environment. Every Kafka engine table feeds a materialized view, which
-- writes into a MergeTree table; the Kafka tables themselves hold nothing.

CREATE DATABASE IF NOT EXISTS wiki;
CREATE DATABASE IF NOT EXISTS ops;

-- 1. Every record on the source topic, duplicates included: the denominator for
--    completeness, plus the injected-fault tag as ground truth.
CREATE TABLE IF NOT EXISTS wiki.recentchange_kafka (
  event_id    String,
  event_time  DateTime64(3, 'UTC'),
  wiki        String,
  change_type String,
  bot         Bool,
  ingested_at DateTime64(3, 'UTC')
) ENGINE = Kafka SETTINGS
  kafka_broker_list = '${KAFKA_BOOTSTRAP}',
  kafka_topic_list = 'wiki.recentchange',
  kafka_group_name = 'clickhouse-recentchange',
  kafka_format = 'AvroConfluent',
  format_avro_schema_registry_url = '${SCHEMA_REGISTRY_URL}',
  kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS wiki.recentchange_raw (
  event_id        String,
  event_time      DateTime64(3, 'UTC'),
  wiki            LowCardinality(String),
  change_type     LowCardinality(String),
  bot             Bool,
  ingested_at     DateTime64(3, 'UTC'),
  fault           LowCardinality(String),
  kafka_partition UInt16,
  kafka_offset    UInt64,
  kafka_ts        DateTime64(3, 'UTC')
) ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (toStartOfMinute(event_time), event_id)
TTL toDate(event_time) + INTERVAL 3 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.recentchange_mv TO wiki.recentchange_raw AS
SELECT event_id, event_time, wiki, change_type, bot, ingested_at,
       if(has(_headers.name, 'wikistream-fault'),
          _headers.value[indexOf(_headers.name, 'wikistream-fault')], '') AS fault,
       _partition AS kafka_partition, _offset AS kafka_offset,
       toDateTime64(ifNull(_timestamp_ms, now64(3)), 3, 'UTC') AS kafka_ts
FROM wiki.recentchange_kafka;

-- 2. Flink's per-minute windows (upsert-kafka). Keyed by (window_start, wiki); a window that
--    Flink emits again after a restart replaces the earlier row, so replays never add up.
CREATE TABLE IF NOT EXISTS wiki.edits_per_minute_kafka (
  window_start      DateTime64(3, 'UTC'),
  wiki              String,
  window_end        DateTime64(3, 'UTC'),
  events            Int64,
  edits             Int64,
  new_pages         Int64,
  log_events        Int64,
  categorize_events Int64,
  bot_events        Int64,
  distinct_users    Int64,
  bytes_added       Int64,
  bytes_removed     Int64,
  max_event_time    DateTime64(3, 'UTC'),
  max_ingested_at   DateTime64(3, 'UTC')
) ENGINE = Kafka SETTINGS
  kafka_broker_list = '${KAFKA_BOOTSTRAP}',
  kafka_topic_list = 'wiki.edits_per_minute',
  kafka_group_name = 'clickhouse-windows',
  kafka_format = 'AvroConfluent',
  format_avro_schema_registry_url = '${SCHEMA_REGISTRY_URL}',
  kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS wiki.edits_per_minute (
  window_start      DateTime64(3, 'UTC'),
  wiki              LowCardinality(String),
  window_end        DateTime64(3, 'UTC'),
  events            Int64,
  edits             Int64,
  new_pages         Int64,
  log_events        Int64,
  categorize_events Int64,
  bot_events        Int64,
  distinct_users    Int64,
  bytes_added       Int64,
  bytes_removed     Int64,
  max_event_time    DateTime64(3, 'UTC'),
  max_ingested_at   DateTime64(3, 'UTC'),
  emitted_at        DateTime64(3, 'UTC'),
  arrived_at        DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
) ENGINE = ReplacingMergeTree(emitted_at)
PARTITION BY toDate(window_start)
ORDER BY (window_start, wiki)
TTL toDate(window_start) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.edits_per_minute_mv TO wiki.edits_per_minute AS
SELECT *, toDateTime64(ifNull(_timestamp_ms, now64(3)), 3, 'UTC') AS emitted_at, now64(3, 'UTC') AS arrived_at
FROM wiki.edits_per_minute_kafka;

-- Every emission, not deduplicated: shows how many times Flink re-emitted a window.
CREATE TABLE IF NOT EXISTS wiki.window_emissions (
  window_start DateTime64(3, 'UTC'),
  wiki         LowCardinality(String),
  events       Int64,
  emitted_at   DateTime64(3, 'UTC'),
  arrived_at   DateTime64(3, 'UTC')
) ENGINE = MergeTree ORDER BY (window_start, wiki, emitted_at)
TTL toDate(window_start) + INTERVAL 7 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.window_emissions_mv TO wiki.window_emissions AS
SELECT window_start, wiki, events, toDateTime64(ifNull(_timestamp_ms, now64(3)), 3, 'UTC') AS emitted_at,
       now64(3, 'UTC') AS arrived_at
FROM wiki.edits_per_minute_kafka;

-- 3. Events that arrived behind the watermark. Keyed by event id, so a replay of the late
--    topic cannot count an event twice.
CREATE TABLE IF NOT EXISTS wiki.recentchange_late_kafka (
  event_id             String,
  event_time           DateTime64(3, 'UTC'),
  wiki                 String,
  change_type          String,
  bot                  Bool,
  ingested_at          DateTime64(3, 'UTC'),
  watermark_at_arrival DateTime64(3, 'UTC')
) ENGINE = Kafka SETTINGS
  kafka_broker_list = '${KAFKA_BOOTSTRAP}',
  kafka_topic_list = 'wiki.recentchange.late',
  kafka_group_name = 'clickhouse-late',
  kafka_format = 'AvroConfluent',
  format_avro_schema_registry_url = '${SCHEMA_REGISTRY_URL}',
  kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS wiki.recentchange_late (
  event_id             String,
  event_time           DateTime64(3, 'UTC'),
  wiki                 LowCardinality(String),
  change_type          LowCardinality(String),
  bot                  Bool,
  ingested_at          DateTime64(3, 'UTC'),
  watermark_at_arrival DateTime64(3, 'UTC'),
  emitted_at           DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(emitted_at)
PARTITION BY toDate(event_time)
ORDER BY event_id
TTL toDate(event_time) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.recentchange_late_mv TO wiki.recentchange_late AS
SELECT *, toDateTime64(ifNull(_timestamp_ms, now64(3)), 3, 'UTC') AS emitted_at
FROM wiki.recentchange_late_kafka;

-- 4. Dead letters: the raw bytes and the reason header.
CREATE TABLE IF NOT EXISTS wiki.recentchange_dlq_kafka (raw String)
ENGINE = Kafka SETTINGS
  kafka_broker_list = '${KAFKA_BOOTSTRAP}',
  kafka_topic_list = 'wiki.recentchange.dlq',
  kafka_group_name = 'clickhouse-dlq',
  kafka_format = 'RawBLOB',
  kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS wiki.recentchange_dlq (
  received_at DateTime64(3, 'UTC'),
  reason      LowCardinality(String),
  detail      String,
  source      LowCardinality(String),
  fault       LowCardinality(String),
  raw         String
) ENGINE = MergeTree ORDER BY received_at
TTL toDate(received_at) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.recentchange_dlq_mv TO wiki.recentchange_dlq AS
SELECT toDateTime64(ifNull(_timestamp_ms, now64(3)), 3, 'UTC') AS received_at,
       _headers.value[indexOf(_headers.name, 'error.reason')] AS reason,
       _headers.value[indexOf(_headers.name, 'error.detail')] AS detail,
       _headers.value[indexOf(_headers.name, 'source')] AS source,
       if(has(_headers.name, 'wikistream-fault'),
          _headers.value[indexOf(_headers.name, 'wikistream-fault')], '') AS fault,
       raw
FROM wiki.recentchange_dlq_kafka;

-- 5. What users query: on-time windows plus late events folded into their own minute.
CREATE VIEW IF NOT EXISTS wiki.edits_per_minute_corrected AS
SELECT minute, wiki, sum(on_time) AS on_time_events, sum(late) AS late_events,
       sum(on_time) + sum(late) AS events
FROM (
  SELECT window_start AS minute, wiki, events AS on_time, 0 AS late FROM wiki.edits_per_minute FINAL
  UNION ALL
  SELECT toStartOfMinute(event_time) AS minute, wiki, 0 AS on_time, count() AS late
  FROM wiki.recentchange_late FINAL GROUP BY minute, wiki
)
GROUP BY minute, wiki;

-- 6. Alert history from Alertmanager's webhook, for incident timelines.
CREATE TABLE IF NOT EXISTS ops.alert_events (
  received_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
  status      LowCardinality(String),
  alertname   LowCardinality(String),
  severity    LowCardinality(String),
  slo         LowCardinality(String),
  starts_at   DateTime64(3, 'UTC'),
  ends_at     Nullable(DateTime64(3, 'UTC')),
  summary     String,
  fingerprint String
) ENGINE = MergeTree ORDER BY received_at;
