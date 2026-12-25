# Design decisions

## 1. Source: Wikimedia EventStreams, with a synthetic twin

The `recentchange` stream (https://stream.wikimedia.org/v2/stream/recentchange) is a public
Server-Sent Events feed of every edit, page creation, log action and category change on all
Wikimedia wikis, roughly 2.9 MB of JSON a minute when it was checked on 21 Dec 2026. It has
the properties a streaming pipeline has to handle: unbounded, bursty, keyed by a UUID
(`meta.id`), with an event time (`meta.dt`) that differs from arrival time, and a resume
cursor (`Last-Event-ID`) that replays events around a reconnect.

The build machine for the measured runs could not reach Wikimedia (its network policy
blocks the host), so `SOURCE=synthetic` generates events with the same JSON shape (checked
against real events, kept as `tests/fixtures/recentchange_sample.jsonl`) and runs them
through the same mapping, validation and producer code. The synthetic source also injects
faults on purpose and tags each record with a Kafka header (`wikistream-fault`), which gives
ground truth no live feed can: every duplicate, out-of-order, late and invalid event is
known, so the counts in ClickHouse can be checked exactly. `SOURCE=live` is the default and
the CI end-to-end job is written to run a live smoke test (the workflow has not run on GitHub
yet); `make capture` records the live feed for
`SOURCE=replay`.

## 2. The contract: Avro in a Schema Registry, BACKWARD, producers cannot register

- The upstream JSON is nested and loosely typed; the topic carries a flat Avro record
  (`schemas/wiki.recentchange-value.avsc`), with `meta.dt` as `timestamp-millis`, so
  consumers do not each re-parse ISO strings.
- Subject naming is the default `TopicNameStrategy` (`wiki.recentchange-value`).
- Compatibility is **BACKWARD**: a consumer on the new schema can read every record already
  on the topic. That is the right rule when consumers (Flink, ClickHouse) are upgraded before
  producers, and Kafka retains old records for a day. Adding an optional field with a default
  passes; renaming or retyping a field does not.
- The producer runs with `auto.register.schemas=false`. Only `wikistream init` (from the main
  branch's `schemas/`) registers, so a producer built with an unreviewed schema fails to
  serialize and its events go to the dead-letter topic instead of reaching consumers.
- The schema gate asks a real Schema Registry, not a re-implementation of the rules: register
  the base branch's schemas, then `POST /compatibility/subjects/<subject>/versions/latest`
  with the pull request's. `docs/results/schema_gate_breaking_change.txt` is the output on a
  commit that renames `event_time`.
- Flink's Avro sinks register their own (generated) schemas for the window and late topics.
  Those are internal topics; the contract that other teams depend on is the source topic.

## 3. Flink SQL, not Spark Structured Streaming

The plan allowed either. Flink was chosen because the three things this project has to show
are first-class in Flink SQL: event-time watermarks declared on the source table,
`CURRENT_WATERMARK()` to route late events instead of dropping them silently, and
per-record deduplication with state TTL. Spark Structured Streaming can do the windows, but
late data past the watermark is dropped with no side output, and deduplication of a
streaming key needs `dropDuplicatesWithinWatermark`, which couples the two bounds.

The whole job is one SQL file (`flink/sql/windows.sql`), submitted by the SQL client, so it
reads like the design.

## 4. Duplicates, out-of-order and late events

```
source --> dedup (event_id, keep first, state TTL 1 h) --+--> on time --> 1-minute tumbling window per wiki --> upsert-kafka
                                                          +--> late (behind watermark) --> late topic
```

- **Duplicates** come from SSE reconnects (the stream resumes from the cursor and re-sends)
  and, in principle, producer retries (prevented by the idempotent producer). The job keeps
  the first copy per `event_id` (`ROW_NUMBER() ... ORDER BY proc_time` = 1, which Flink
  plans as an append-only deduplication that keeps the event-time attribute, so windows can
  follow it). Deduplication runs before the late split, so a late copy of an on-time event
  is dropped too.
- **Out-of-order** events inside the 30 s watermark bound are simply counted in their own
  minute: the window for minute M is emitted when the watermark passes M+60 s.
- **Late** events would be dropped by the window operator without a trace. An event counts
  as on time only if it is ahead of the watermark **and** reached ingest within 30 s of its
  event time; anything else goes to `wiki.recentchange.late` with the bound it missed, and
  the serving view adds it to its own minute. The arrival test is what keeps restarts
  correct (section 7). The 30 s bound is a trade-off between freshness (a window closes 30 s
  after its end) and how much of the data takes the slower late path; the measured share is
  in the README.
- **Idle partitions** do not hold the watermark back: `table.exec.source.idle-timeout` 15 s.

## 5. Idempotent sink: upsert-kafka into ReplacingMergeTree

Flink's state is exactly-once with checkpoints every 10 s, but the Kafka sinks are
at-least-once: after a restart the job rewinds to the last checkpoint and emits some windows
again. The window topic is an `upsert-kafka` table keyed by `(window_start, wiki)`, and
ClickHouse stores it in a `ReplacingMergeTree` with the same key and the Kafka timestamp as
the version. A re-emitted window replaces the earlier row, so replays can never add up;
queries read with `FINAL`. The late table is keyed by `event_id` the same way.
`wiki.window_emissions` keeps every emission un-deduplicated, which is how the drill shows
that windows were re-emitted after the restore and still not double counted.

Iceberg was the other option in the plan. ClickHouse was chosen because the serving layer
has to answer SLI probes every 15 s with sub-second queries, and its Kafka engine reads Avro
straight from the Schema Registry with no extra connector.

## 6. Observability: OpenTelemetry for traces and app metrics, Prometheus for alerts

- The Python services (ingest, SLO exporter, scenario) use the OpenTelemetry SDK and send
  OTLP to a Collector, which exports metrics to Prometheus and traces to Jaeger. Producer
  spans inject W3C `traceparent` into the Kafka record headers, so a sampled event can be
  followed from the producer to the record on the topic. Sampling is 2% (parent-based).
- Flink reports checkpoint and job-restart spans through its OpenTelemetry trace reporter
  (to the same Collector), and metrics through its Prometheus reporter, whose metric names
  the runbook uses (watermarks, consumer lag, restarts).
- SLIs are measured where users read the data: ClickHouse. The SLO exporter turns probes
  into counters (good/bad), Prometheus recording rules turn counters into error ratios per
  window, and alert rules compare them with burn-rate thresholds. See `docs/slos.md`.
- Alertmanager posts to a webhook in the SLO exporter, which stores notifications in
  `ops.alert_events`, so an incident timeline can be rebuilt from data. That table shares the fate
  of ClickHouse, so the webhook also logs each notification and answers 503 until it is stored,
  and Alertmanager sends it again. In production the page goes to a pager outside the stack.

## 7. What the completeness SLO caught during the build

On the first long run I recreated the Flink job manager to change a setting and resubmitted
the job. Within five minutes `CompletenessBudgetBurnFast` paged: minute 20:33 served 2 of
2,290 events and minute 20:32 served 550 of 2,395. Two separate faults:

1. **A resubmitted job started empty.** The job manager holds running jobs in memory in this
   single-node set-up, so recreating it lost the job. The new job resumed from the consumer
   group's committed offsets but without window state, so the minute that was open when the
   old job died was never recounted. Fix: `submit-job.sh` restores from the newest retained
   checkpoint on the shared volume. Re-tested by recreating the job manager and task manager
   mid-run: the job restored from checkpoint 8 and every minute served exactly what was
   ingested.
2. **No watermark yet means "on time".** Flink does not checkpoint watermarks, so a new or
   restored job sees `CURRENT_WATERMARK() IS NULL` until its sources emit one. Old
   out-of-order events read in that gap passed the on-time filter, built one-row windows
   for minute 20:32, which had already been served, and the upsert replaced the full rows
   with them.

The first fix for the second fault used the clock while the watermark was NULL (now minus
30 s). The outage drill passed with it, so I added a harsher test: `docker kill` on the task
manager six seconds after a window fired, restart a minute later. One minute then served
2,375 events for 2,374 ingested. The planner evaluates the classification once per branch,
in two operators, and two clock readings a few microseconds apart had sent one event down
both paths. The final rule uses no clock: an event is on time only if it is ahead of the
watermark and reached ingest within 30 s of its event time. Both inputs travel with the
record, so every reading of it gets the same answer. And it covers the restart case: an event
whose window had already fired at the checkpoint must have reached ingest more than 30 s
after its event time (the watermark trails ingest by at least that), so it takes the late
path instead of overwriting a served row.

Making the job graph share one deduplication came from the same review: the first plan had
two `Deduplicate` operators, one per branch, which doubles the state.

One edge remains and is documented rather than hidden: watermarks are the minimum across
partitions, so with skew between partitions an event can be behind the watermark while
having arrived within 30 s. If a restart replays such an event and the rebuilt watermark is
lower, it can be counted on time after having gone to the late path before. The completeness
SLO scores over-counting as bad, so it would show up; the drills and the hard-kill test did
not hit it.

## 8. What is not production-grade, on purpose

- One Kafka broker (replication factor 1), one Flink job manager without high availability,
  one ClickHouse node. In production: 3 brokers with `min.insync.replicas=2`, Flink HA with
  checkpoints on object storage, and a replicated ClickHouse cluster.
- No authentication on Kafka, the registry or ClickHouse beyond a local password.
- The demo alert profile compresses time 6x so that drills finish in minutes.
- The synthetic source's mix of wikis and change types is a rough shape, not a measurement;
  the throughput numbers measure the pipeline, not Wikimedia.
