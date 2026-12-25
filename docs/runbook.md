# Runbook: wikistream SLO alerts

Every alert carries `slo`, `severity` and a `runbook` link to a section here. Page alerts
(`severity=page`) mean users are affected now; ticket alerts mean the error budget is
draining slowly or a component needs attention during working hours.

Useful commands (from the project folder):

```bash
make status                                   # Flink job state, SLIs, firing alerts
docker compose ps                             # which containers are up
docker compose logs --tail 100 <service>      # ingest, jobmanager, taskmanager, clickhouse, slo
curl -s localhost:8000/sli                    # data age and the latest completeness ratio
```

## freshness

**Alerts:** `FreshnessBudgetBurnFast` (page), `FreshnessBudgetBurnSlow` (ticket), and the
production-window versions `FreshnessBudgetBurn1h/6h/3d`.

**Meaning:** the newest per-minute row in `wiki.edits_per_minute` is more than 150 s past
its window end for a large share of probes. Dashboards and anyone querying ClickHouse see
old numbers.

**Diagnose, in order** (the first failing check is usually the cause):

1. Is the Flink job running? `make status`, or http://localhost:8088.
   - `RESTARTING` or `CREATED` with 0 available task slots: the task manager is gone. Go to
     [flink](#flink).
   - `FAILED`: read the exception on the job's page, then [flink](#flink).
2. Are events arriving? In Prometheus:
   `sum(rate(wikistream_ingest_events_total{outcome="produced"}[1m]))`. Zero means the
   source is down: see [ingest](#ingest).
3. Is the watermark moving? In Prometheus, `flink_taskmanager_job_task_operator_currentInputWatermark`.
   A flat watermark with events arriving means a stalled partition; the job sets a 15 s idle
   timeout, so check for a partition with old event times (a replayed capture, a clock skew).
4. Is ClickHouse consuming? `SELECT max(arrived_at) FROM wiki.edits_per_minute` against
   `SELECT max(window_end) FROM wiki.edits_per_minute`, and `docker compose logs clickhouse`
   for Kafka engine errors (schema registry unreachable, Avro decode errors). If ClickHouse does
   not answer at all, start it with `docker compose up -d clickhouse`. It reads on from Kafka.

**Fix and verify:** apply the fix for the failing component. Then watch `curl localhost:8000/sli`:
`data_age_s` falls below 150 once the job has caught up with the Kafka backlog (it replays
from the last checkpoint), and the page alert resolves about a minute later, when the short
(1 minute) window is clean. Then run the [completeness check](#after-any-incident).

## completeness

**Alerts:** `CompletenessBudgetBurnFast` (page), `CompletenessBudgetBurnSlow` (ticket),
`CompletenessBudgetBurn1h/6h/3d`.

**Meaning:** for minutes that closed at least 5 minutes ago, the served count
(`wiki.edits_per_minute_corrected`: on-time windows plus late events) differs from the
number of distinct events ingested (`wiki.recentchange_raw`). Fewer means events were lost;
more means double counting. Both are scored as bad.

**Diagnose:**

1. Which minutes and how far off?
   ```sql
   SELECT r.minute, r.expected, c.served, c.served - r.expected AS diff
   FROM (SELECT toStartOfMinute(event_time) AS minute, uniqExact(event_id) AS expected
         FROM wiki.recentchange_raw WHERE event_time > now() - INTERVAL 2 HOUR GROUP BY minute) r
   LEFT JOIN (SELECT minute, sum(events) AS served FROM wiki.edits_per_minute_corrected
              GROUP BY minute) c USING (minute)
   WHERE c.served != r.expected ORDER BY minute;
   ```
2. Served < expected: were late events dropped? Check the late topic is consumed
   (`SELECT max(emitted_at) FROM wiki.recentchange_late`). Was the Flink job started with a
   fresh consumer group (`scan.startup.mode`) after an incident, skipping a range? Was the
   deduplication state lost and an id seen in two minutes (impossible for a single id with a
   single event time, so suspect upstream changing `meta.dt` on a replay)?
3. Served > expected: is the serving table being read without `FINAL` (re-emitted windows
   are separate rows until ClickHouse merges them)? Was the late topic replayed into a
   non-deduplicating table?

**Fix:** a missing range can be rebuilt by restarting the Flink job from an earlier
checkpoint or savepoint (the sink is idempotent, so replaying is safe), or by rebuilding
the minute in ClickHouse from `wiki.recentchange_raw`.

## flink

**Alert:** `FlinkJobNotRunning` (ticket), and usually a freshness page shortly after.

1. `docker compose ps taskmanager`. If it is stopped or restarting:
   `docker compose start taskmanager` (or `docker compose up -d taskmanager`).
2. The job manager restarts the job with exponential back-off (2 s up to 20 s) and restores
   state and Kafka offsets from the latest completed checkpoint (every 10 s). Confirm on the
   job's Checkpoints tab: "Latest Restore".
3. If the job is `FAILED` or gone (the job manager restarted, which loses running jobs in
   this single-node set-up): `docker compose run --rm flink-job`. It is idempotent (it only
   submits when no job with the name is active) and restores from the newest retained
   checkpoint, so windows and deduplication state carry on. Starting without state
   (`RESTORE_FROM_CHECKPOINT=none`) loses the window that was open and is only for a
   changed SQL job whose old state no longer fits; run the completeness check afterwards.
4. Verify: all tasks RUNNING, `flink_taskmanager_job_task_operator_KafkaSourceReader_KafkaConsumer_records_lag_max`
   falling, data age back under 150 s.

## ingest

**Alert:** `IngestStalled` (ticket).

1. `docker compose logs --tail 50 ingest`. With `SOURCE=live`, look for HTTP errors from
   stream.wikimedia.org (429 means too many connections from this IP; 403 means blocked
   by a network policy) and for reconnect loops.
2. The ingest service resumes the stream with `Last-Event-ID` after any disconnect, and saves
   that position in `data/ingest_cursor.json` every 5 seconds, once Kafka has the events. So an
   outage or a restart of up to 24 hours loses nothing that Wikimedia still retains
   (EventStreams keeps about 7 days). After a longer stop it starts at the live edge and logs the
   size of the gap. Events re-sent around the cut are removed by the Flink job's deduplication,
   which remembers an event for 1 hour (`DEDUP_TTL`). After a crash and a stop of more than an
   hour, up to about 5 seconds of events can therefore be counted twice, in minutes that were
   already scored. The completeness query below finds them.
   While ingest catches up, freshness stays bad and the page keeps firing: every event older than
   30 seconds takes the late path, and the probe reads the on-time table. The totals of the gap
   come back in `wiki.edits_per_minute_corrected`. Its split by type, bots, users and bytes does
   not, because late events are only counted.
3. `docker compose restart ingest` if the process is stuck. The log says `resuming the stream`.
4. The completeness SLO compares with the events that were ingested, so it cannot see events
   that ingest never read. A gap shows as quiet minutes in `wiki.recentchange_raw`.

## slo-probes

**Alert:** `SloProbesMissing` (ticket).

No probe has been scored for 5 minutes, so the burn-rate alerts cannot fire whatever happens.

1. `docker compose ps slo otel-collector` and `docker compose logs --tail 50 slo`.
2. `curl -s localhost:8000/sli`: `probes` should grow by one every 15 seconds.
3. Right after a first start this is normal until the first window is served.

## dead-letters

**Alert:** `DeadLetterRateHigh` (ticket).

1. What is failing?
   `SELECT reason, count(), any(detail), any(raw) FROM wiki.recentchange_dlq WHERE received_at > now() - INTERVAL 1 HOUR GROUP BY reason`
2. `unknown_type`, `bad_type`, `missing_*`: the upstream schema changed (a new change type,
   a field moved). Decide whether the contract needs a new optional field; change
   `schemas/wiki.recentchange-value.avsc` under BACKWARD rules (`wikistream compat` checks
   it), register it with `wikistream init`, then deploy the ingest mapping.
3. `mapping_error`: an event the mapping code cannot handle, with the Python error in `detail`. It
   goes here instead of stopping ingest, which would read it again after every restart. Add the
   case to `events.to_record` with its own reason.
4. `avro_serialization`: the producer's schema does not match the registered one (a deploy
   with an unregistered schema). Register it, or roll the producer back.
5. Dead letters keep the raw event, so they can be fixed and replayed onto the main topic.

## After any incident

Prove nothing was lost or counted twice for the incident's minutes, after the late path has
settled (5 minutes after the last affected minute): run the completeness query above for the
time range. `make drill` (graceful stop, alert must fire and resolve) and `make drill-kill`
(SIGKILL the moment windows are written, so Flink must re-emit them) do this automatically
and write the result to `docs/results/`.
If ClickHouse was down, `ops.alert_events` got the page only afterwards: `received_at` is when it was
stored, `starts_at` is when it fired, and `docker compose logs slo` has it from the first minute.
Write down the timeline (detected, acknowledged, mitigated, resolved) and the budget spent:
`1 - avg_over_time(slo:freshness:error_ratio_rate1m[30d])` against the 99% objective.
