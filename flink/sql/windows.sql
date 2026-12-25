-- Wikimedia recent changes: deduplicate, split late events, count per wiki per minute.
-- Placeholders like ${SOURCE_TOPIC} are filled by docker/flink/submit-job.sh from the environment.

SET 'pipeline.name' = '${JOB_NAME}';
SET 'parallelism.default' = '2';
-- Exactly-once state: on a restart the job rewinds Kafka offsets to the last checkpoint
-- and rebuilds windows from there. The sinks are at-least-once; the serving tables in
-- ClickHouse are keyed, so re-emitted rows replace themselves (idempotent sink).
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'restart-strategy.type' = 'exponential-delay';
SET 'restart-strategy.exponential-delay.initial-backoff' = '2s';
SET 'restart-strategy.exponential-delay.max-backoff' = '20s';
SET 'restart-strategy.exponential-delay.attempts-before-reset-backoff' = '1000';
-- A partition with no traffic must not hold the watermark back for ever.
SET 'table.exec.source.idle-timeout' = '15s';
-- Deduplication state per event id is kept this long after the first copy (later copies do not extend it).
SET 'table.exec.state.ttl' = '${DEDUP_TTL}';
-- Event times are UTC.
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE recentchange (
  event_id        STRING,
  event_time      TIMESTAMP(3),
  rc_timestamp    TIMESTAMP(3),
  wiki            STRING,
  server_name     STRING,
  change_type     STRING,
  page_namespace  INT,
  title           STRING,
  user_name       STRING,
  bot             BOOLEAN,
  minor           BOOLEAN,
  length_old      INT,
  length_new      INT,
  revision_new    BIGINT,
  ingested_at     TIMESTAMP(3),
  source_cursor   STRING,
  proc_time AS PROCTIME(),
  -- Bounded out-of-orderness: an event may arrive up to WATERMARK_DELAY_S after a newer one
  -- and still be counted in its own minute.
  WATERMARK FOR event_time AS event_time - INTERVAL '${WATERMARK_DELAY_S}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '${SOURCE_TOPIC}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = '${GROUP_ID}',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'group-offsets',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}'
);

-- 1. Deduplicate on the event id, keeping the first copy seen. Copies come from SSE
--    reconnects (the stream resumes from the last cursor and replays) and producer retries.
CREATE TEMPORARY VIEW recentchange_first AS
SELECT event_id, event_time, wiki, change_type, user_name, bot, length_old, length_new, ingested_at
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS copy_no
  FROM recentchange
)
WHERE copy_no = 1;

-- 2. Split into on time and late. An event is on time only if it is ahead of the watermark
--    AND reached ingest within WATERMARK_DELAY_S of its event time. Out-of-order events inside
--    the bound reach their own window; late events would be dropped silently by the window,
--    so they go to a late topic and the serving layer folds them into their minute.
--    Why the arrival test: Flink does not checkpoint watermarks, so after a start or restore
--    CURRENT_WATERMARK is NULL until the sources emit one. Treating those records as on time let
--    old out-of-order events build one-row windows for minutes already served, and the upsert
--    replaced the full rows. The arrival test needs no watermark and gives the same answer
--    every time a record is read: an event whose window had already fired at the checkpoint
--    must have reached ingest more than the bound after its event time, so it takes the late
--    path. A clock-based bound was tried first; the planner evaluates the class once per
--    branch, and two clock readings a few microseconds apart sent one event both ways.
CREATE TEMPORARY VIEW classified AS
SELECT *,
       CASE
         WHEN CURRENT_WATERMARK(event_time) IS NULL
           OR CURRENT_WATERMARK(event_time) < ingested_at - INTERVAL '${WATERMARK_DELAY_S}' SECOND
         THEN ingested_at - INTERVAL '${WATERMARK_DELAY_S}' SECOND
         ELSE CURRENT_WATERMARK(event_time)
       END AS late_bound
FROM recentchange_first;

CREATE TEMPORARY VIEW on_time AS
SELECT * FROM classified WHERE event_time > late_bound;

CREATE TABLE edits_per_minute (
  window_start      TIMESTAMP(3),
  wiki              STRING,
  window_end        TIMESTAMP(3),
  events            BIGINT,
  edits             BIGINT,
  new_pages         BIGINT,
  log_events        BIGINT,
  categorize_events BIGINT,
  bot_events        BIGINT,
  distinct_users    BIGINT,
  bytes_added       BIGINT,
  bytes_removed     BIGINT,
  max_event_time    TIMESTAMP(3),
  max_ingested_at   TIMESTAMP(3),
  PRIMARY KEY (window_start, wiki) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = '${WINDOWS_TOPIC}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'avro-confluent',
  'key.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.fields-include' = 'ALL'
);

CREATE TABLE recentchange_late (
  event_id            STRING,
  event_time          TIMESTAMP(3),
  wiki                STRING,
  change_type         STRING,
  user_name           STRING,
  bot                 BOOLEAN,
  length_old          INT,
  length_new          INT,
  ingested_at         TIMESTAMP(3),
  watermark_at_arrival TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = '${LATE_TOPIC}',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'event_id',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.fields-include' = 'ALL'
);

EXECUTE STATEMENT SET
BEGIN

INSERT INTO edits_per_minute
SELECT
  window_start,
  wiki,
  window_end,
  COUNT(*)                                                         AS events,
  COUNT(*) FILTER (WHERE change_type = 'edit')                     AS edits,
  COUNT(*) FILTER (WHERE change_type = 'new')                      AS new_pages,
  COUNT(*) FILTER (WHERE change_type = 'log')                      AS log_events,
  COUNT(*) FILTER (WHERE change_type = 'categorize')               AS categorize_events,
  COUNT(*) FILTER (WHERE bot)                                      AS bot_events,
  COUNT(DISTINCT user_name)                                        AS distinct_users,
  COALESCE(SUM(GREATEST(COALESCE(length_new, 0) - COALESCE(length_old, 0), 0)), 0) AS bytes_added,
  COALESCE(SUM(GREATEST(COALESCE(length_old, 0) - COALESCE(length_new, 0), 0)), 0) AS bytes_removed,
  MAX(event_time)                                                  AS max_event_time,
  MAX(ingested_at)                                                 AS max_ingested_at
FROM TABLE(TUMBLE(TABLE on_time, DESCRIPTOR(event_time), INTERVAL '${WINDOW_MINUTES}' MINUTE))
GROUP BY window_start, window_end, wiki;

INSERT INTO recentchange_late
SELECT event_id, event_time, wiki, change_type, user_name, bot, length_old, length_new,
       ingested_at, late_bound
FROM classified
WHERE event_time <= late_bound;

END;
