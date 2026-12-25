# Wikimedia streaming with schema governance and SLOs: Kafka, Schema Registry, Flink SQL, OpenTelemetry

By Matiwos Desalegn ([matidata.ethioneural.com](https://matidata.ethioneural.com/)). MIT licensed.

Every edit on every Wikimedia wiki, as it happens, through a streaming pipeline that is run
the way a production one should be: an Avro contract in a Schema Registry with a
compatibility gate for schema changes, a Flink SQL job that handles duplicates, out-of-order
and late events explicitly, an idempotent sink, OpenTelemetry traces and metrics, and two SLOs
(freshness and completeness) with multiwindow burn-rate alerts and a written runbook that an
outage drill follows end to end.

![Walkthrough](docs/images/walkthrough.gif)

[Watch the 1080p walkthrough (MP4)](docs/video/walkthrough.mp4) or [on YouTube](https://youtu.be/d1q__JlnSH4). It is a captioned slideshow made
from saved logs, charts and results of runs on the synthetic source, not a screen recording.

```
make build
make up                 # live Wikimedia EventStreams feed (SOURCE=synthetic to run offline)
make scenario           # acceptance: duplicates, out-of-order, late and invalid events
make drill              # outage drill: alert fires, runbook recovers, completeness is proved
```

Measured on a 4 vCPU, 16 GB machine, with the synthetic source at 40 events a second (the
build machine's network blocks Wikimedia; see "Measured results" for what that means):

- **Exact under failure:** 48,034 distinct events in a 20-minute run, every one served once,
  in its own minute, on time or through the late path; 20 of 20 minutes exact.
- **Duplicates, out-of-order and late events handled on purpose:** 332 copies removed, 491
  out-of-order events counted in their own minute, 43 late events folded back in, 23 broken
  events sent to the dead-letter topic with a reason.
- **Fresh:** a minute's counts are queryable in ClickHouse 34 s after the minute ends (p50;
  p99 36 s), against a 30 s watermark bound.
- **Outage drill:** with the Flink task manager stopped, the burn-rate page fired after
  3 min 25 s; the runbook restart had the job running from its checkpoint in 30 s and data
  fresh again in 45 s; all 19,263 events of the 8 affected minutes served exactly once.
- **Hard kill:** `SIGKILL` the moment windows were written: Flink re-emitted 18 windows after
  the restore and the served counts did not move.
- **The SLO found two real bugs during the build**, both fixed and re-tested
  ([docs/decisions.md](docs/decisions.md), section 7).

## Architecture

```mermaid
flowchart LR
  W[Wikimedia EventStreams<br/>recentchange, SSE]
  SY[synthetic twin<br/>same JSON, tagged faults]
  subgraph ingest[ingest service]
    I[validate + map<br/>Last-Event-ID resume]
  end
  subgraph kafka[Kafka 4.1 KRaft]
    T1[(wiki.recentchange<br/>Avro, 3 partitions)]
    DLQ[(wiki.recentchange.dlq)]
    T2[(wiki.edits_per_minute<br/>upsert, compacted)]
    T3[(wiki.recentchange.late)]
  end
  SR[Schema Registry<br/>BACKWARD, no auto-register]
  subgraph flink[Flink 2.2 SQL job]
    D[dedup on event_id<br/>state TTL 1 h]
    C{behind the<br/>watermark?}
    WN[1-minute tumbling<br/>window per wiki]
  end
  subgraph ch[ClickHouse 25.10]
    R[recentchange_raw]
    E[edits_per_minute<br/>ReplacingMergeTree]
    L[recentchange_late]
    V[edits_per_minute_corrected]
  end
  subgraph obs[observability]
    OT[OTel Collector]
    P[Prometheus<br/>SLO rules]
    AM[Alertmanager]
    J[Jaeger]
    S[slo-exporter<br/>SLI probes]
  end
  W --> I
  SY --> I
  I -->|Avro| T1
  I -->|invalid| DLQ
  I -.schema lookup.-> SR
  T1 --> D --> C
  C -->|no| WN --> T2
  C -->|yes| T3
  T1 --> R
  T2 --> E --> V
  T3 --> L --> V
  S -->|probes| V
  S & I --> OT --> P --> AM -->|webhook| S
  OT --> J
  flink -.checkpoint spans.-> OT
```

| Topic | Key | Value | What it holds |
|---|---|---|---|
| `wiki.recentchange` | event id | Avro `org.wikistream.v1.RecentChange` (the contract) | every valid event, copies included; 24 h |
| `wiki.recentchange.dlq` | none | raw JSON, reason in headers | events that failed validation or serialization; 7 days |
| `wiki.edits_per_minute` | (window_start, wiki) | Avro, written by Flink | per-minute counts per wiki; compacted |
| `wiki.recentchange.late` | event id | Avro, written by Flink | events that arrived behind the watermark; 7 days |

| ClickHouse table | Engine | Role |
|---|---|---|
| `wiki.recentchange_raw` | MergeTree | every record on the source topic with its injected-fault tag: the completeness denominator |
| `wiki.edits_per_minute` | ReplacingMergeTree(emitted_at) on (window_start, wiki) | served windows; a re-emitted window replaces itself |
| `wiki.window_emissions` | MergeTree | every emission, to count re-emissions after a restore |
| `wiki.recentchange_late` | ReplacingMergeTree on event_id | late events |
| `wiki.edits_per_minute_corrected` | view | what users query: on-time windows plus late events in their own minute |
| `wiki.recentchange_dlq` | MergeTree | dead letters with reason |
| `ops.alert_events` | MergeTree | Alertmanager notifications, for incident timelines. While ClickHouse is down they are only in the log of `slo` |

| Service | UI |
|---|---|
| Flink | http://localhost:8088 |
| Prometheus (alerts, rules) | http://localhost:9090/alerts |
| Alertmanager | http://localhost:9093 |
| Jaeger (traces) | http://localhost:16686 |
| ClickHouse | http://localhost:8123/play (wiki / wiki) |
| Schema Registry | http://localhost:8081/subjects |

## The contract and the schema gate

`schemas/wiki.recentchange-value.avsc` is the contract for the source topic. The registry
enforces **BACKWARD** compatibility, and the producer runs with auto-registration off, so
only `wikistream init` (from the main branch) can put a new schema in front of consumers.

The `schema-gate` job in the CI workflow is written to start Kafka and a real Schema Registry,
register the base branch's schemas (what is deployed), and ask the registry whether this
commit's schemas are compatible. The workflow has not run on GitHub yet, so the evidence here is
local: the same command, on a commit that renames `event_time` to `dt`, fails
(`docs/results/schema_gate_breaking_change.txt`):

```
$ wikistream compat --register-baseline <base branch>/schemas
baseline  wiki.recentchange-value          id=1  (<base branch>/schemas/wiki.recentchange-value.avsc)
BREAKING   schemas/wiki.recentchange-value.avsc -> wiki.recentchange-value (BACKWARD)
           {errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field 'dt' at path '/fields/1' in the new schema has no default value and is missing in the old schema', additionalInfo:'dt'}
1 schema change(s) would break consumers.
exit code: 1
```

The job also checks the gate both ways: `schemas/evolution/v2-add-optional-field.avsc`
(a new optional field with a default) must pass, and `schemas/evolution/v3-breaking-rename.avsc`
must be rejected. `make demo-breaking` shows both against the running registry.

## The Flink job: duplicates, out-of-order and late events

One SQL file, `flink/sql/windows.sql`:

1. **Deduplicate** on `event_id`, keeping the first copy (state TTL 1 hour). Copies come
   from SSE reconnects, which resume from the last cursor and re-send.
2. **Watermark** `event_time - 30 s`: an event may arrive up to 30 s after a newer one and
   still count in its own minute.
3. **Split** into on time and late. An event is on time only if it is ahead of the
   watermark and reached ingest within 30 s of its event time. Late events would be dropped
   silently by the window; they go to `wiki.recentchange.late` instead, and the serving view
   adds them to their own minute. The arrival test gives the same answer every time a record
   is replayed, which is what keeps restarts exact (found the hard way, docs/decisions.md
   section 7).
4. **Count** per wiki per one-minute tumbling window: events, edits, new pages, log and
   category changes, bot events, distinct editors, bytes added and removed.
5. **Upsert** keyed by (window_start, wiki). After a restart Flink re-emits windows from the
   last checkpoint; ClickHouse's ReplacingMergeTree keeps one row per key, so replays never
   add up.

Checkpoints every 10 s (exactly-once state), exponential restart back-off, idle-partition
timeout 15 s. Resubmitting the job restores from the newest retained checkpoint. Both
branches share one source, one deduplication and one classification (one `Deduplicate`
operator in the job graph).

## SLOs and alerts

| SLO | SLI | Objective |
|---|---|---|
| Freshness | probes (every 15 s) where the newest served minute ended at most 150 s ago | 99% |
| Completeness | events counted in their minute / distinct events ingested, scored 5 min after the minute | 99.9% |

Alerts are multiwindow, multi-burn-rate (Google SRE workbook): page at 14.4x over 1 h and
5 min, page at 6x over 6 h and 30 min, ticket at 1x over 3 days and 6 h. A demo profile with
the same burn rates and windows compressed 6x (10 min and 1 min) makes a drill fire in
minutes. Cause alerts (`IngestStalled`, `SloProbesMissing`, `DeadLetterRateHigh`, `FlinkJobNotRunning`) point at
the component. Details: [docs/slos.md](docs/slos.md); runbook: [docs/runbook.md](docs/runbook.md).

## Measured results

All numbers below come from `docs/results/` (JSON written by `make report`, `make scenario`,
`make drill` and `make drill-kill` on the final code, 21 Dec 2026).

**About the source.** The build machine could not reach stream.wikimedia.org (its network
policy blocks the host; a browser on another network showed the feed live, about 2.9 MB of
JSON a minute). So the measured runs use `SOURCE=synthetic`: the same JSON shape as the live
feed, run through the same mapping, validation and producer code, at 40 events a second,
with faults injected on purpose and tagged, which gives exact ground truth. The numbers
measure the pipeline, not Wikimedia. `make up` on a machine with internet access runs the
live feed. The CI end-to-end job includes a live smoke test, which has not run yet.

### Steady state: 20 minutes (`docs/results/run_20261221T2211.md`)

| Measure | Value |
|---|---|
| Distinct events | 48,034 (40.0 a second, 18 wikis) |
| Records on the source topic | 48,366 |
| Copies removed by deduplication | 332 (232 injected duplicates, 100 replayed as after an SSE reconnect) |
| Out-of-order (5 to 25 s) counted in their own minute | 491 |
| Late path (injected late: 43) | 43, late by 105 s at the median |
| Dead letters | 23 (12 missing `meta.id`, 11 unparseable `meta.dt`) |
| Served = ingested | 48,034 = 48,034 (47,991 on time + 43 late); 20 of 20 minutes exact |
| Window end to served in ClickHouse, p50 / p95 / p99 | 33.6 s / 35.9 s / 35.9 s |
| Freshness probe (data age) | 58 to 88 s, every probe under the 150 s threshold |
| Produce to Kafka ack, p50 / p95 | 147 ms / 240 ms (`acks=all`, `linger.ms=50`, histogram estimate) |
| Windows served / re-emitted | 356 / 0 |
| Checkpoints | 172 completed, 0 failed, p50 19 ms, max 101 ms, state 2.9 MB |

In an earlier 20-minute run one injected-late event did not take the late path: a replayed
copy of it had arrived first, on time, and the original was then the duplicate. Ground truth
tags make that kind of thing visible.

### Acceptance scenario (`docs/results/scenario_20261221T2149.json`)

Eleven planned events for one test wiki and one minute, through the running stack:

| Check | Expected | Seen |
|---|---:|---:|
| On-time window (5 events + 1 sent 25 s out of order) | 6 | 6 |
| Late path (1 event sent 120 s late) | 1 | 1 |
| Served for the minute | 7 | 7 |
| Records on the topic (2 copies of on-time events, 1 copy of the late one) | 10 | 10 |
| Distinct events | 7 | 7 |
| Dead letters (1 event without `meta.id`) | 1 | 1 |

### Outage drill (`docs/results/drill_20261221T2217.json`)

`make drill` stops the Flink task manager, waits for the page, keeps the outage at 4
minutes, then follows the runbook (start the task manager) and checks completeness for
every affected minute once the late path has settled.

| Step | Time after the stop |
|---|---:|
| Freshness probe first above 150 s | 1 min 30 s |
| `FreshnessBudgetBurnFast` (page) firing | 3 min 25 s |
| Alertmanager notification stored | 3 min 27 s |
| Runbook: task manager started | 4 min 0 s |
| Job RUNNING, restored from checkpoint 184 | 4 min 30 s |
| Freshness back under 150 s | 4 min 45 s |
| Page resolved | 5 min 40 s |

![Outage drill](docs/results/drill_20261221T2217.png)

Completeness for the 8 minutes around the outage: 19,263 distinct events ingested, 19,263
served, none lost, none double counted. The page needs both the 10-minute and the 1-minute
burn rate above 14.4x: the 1-minute window confirms the problem within a minute, and the
10-minute window needs about 86 s of bad probes, which is why the page comes about two
minutes after the data went stale, and why it resolves a minute after recovery. The cause
alert `FlinkJobNotRunning` fired too, a minute earlier, pointing at the component. The
production-profile alerts (6 h and 3 day windows) also fired: Prometheus held only 35
minutes of history, so those windows were really 35-minute windows. With real history a
4-minute outage would not trip them.

### Hard kill (`docs/results/drill_kill_20261221T2232.json`)

`make drill-kill` watches the window topic and sends `SIGKILL` to the task manager the moment
Flink writes a batch of windows, so the last completed checkpoint is older than the
emission, then starts it again 60 s later. The job was running again 20 s after the restart,
restored from checkpoint 249. Flink re-emitted all 18 windows of minute 22:31; ClickHouse kept
one row per window, and the 4 minutes around the kill served 9,630 events for 9,630
ingested. On an earlier version of the job the same test served 2,375 events for 2,374 in
one minute, which is how the second bug in section 7 of the decisions was found.

### Schema gate

See "The contract and the schema gate" above: the registry rejected the renamed field with
`READER_FIELD_MISSING_DEFAULT_VALUE` and the command exited 1.

## Running it

```bash
cp .env.example .env            # optional: SOURCE, SYNTHETIC_RATE
make build
make up                         # or: make up-synthetic
make status                     # job state, SLIs, firing alerts
make scenario                   # about 4 minutes
make report                     # numbers for the last 30 settled minutes -> docs/results/
make drill                      # about 20 minutes
make drill-kill                 # about 8 minutes
make down                       # or: make reset (deletes all data)
```

Needs Docker with about 6 GB of memory for the containers. `SOURCE=live` needs outbound
HTTPS to stream.wikimedia.org; `make capture` records 10 minutes of it to
`data/capture.jsonl` for `SOURCE=replay`.

Behind a TLS-inspecting proxy, build the app image with the proxy's CA as a build secret:
`docker build --secret id=extra_ca,src=/path/to/ca.pem -f docker/app/Dockerfile .`

## Tests and CI

- `make test`: 52 unit tests: the mapping on six real recentchange events (one per
  change type plus a bot edit), the SSE parser on the live wire format, the synthetic
  source's faults, SLO and burn-rate arithmetic, offline Avro evolution (v2 reads v1
  records, v3 cannot), a restarted ingest resuming where it stopped, and cross-checks between the Flink SQL, compose file, ClickHouse DDL
  and alert rules.
- `make scenario`: the acceptance test, through the running stack.
- CI (`.github/workflows/ci.yml`), set up but not run on GitHub yet; lint, the unit tests and the
  acceptance scenario passed locally. It covers lint (ruff, shellcheck, promtool, amtool), unit
  tests, the schema gate, and an end-to-end job that starts the stack, runs the acceptance scenario and
  a live-feed smoke test of 500 real events.

## Repository layout

```
schemas/                 the Avro contract and two evolution candidates (v2 compatible, v3 breaking)
src/wikistream/          ingest (SSE, synthetic, replay), producer, registry gate, SLO exporter,
                         scenario, drill, report
flink/sql/windows.sql    the Flink job
docker/                  app and Flink images, the idempotent job submitter
clickhouse/init/         serving and measurement tables
prometheus/ alertmanager/ otel/   SLO recording and alert rules, routing, the Collector
docs/                    decisions, SLOs, runbook, measured results
tests/                   unit tests and real-event fixtures
```

## What is not production-grade, on purpose

Single Kafka broker, single Flink job manager without HA, single ClickHouse node, no
authentication. The demo alert profile compresses time. Section 8 of
[docs/decisions.md](docs/decisions.md) lists what a production deployment would change.

## Licence

MIT. Copyright (c) 2026 Matiwos Desalegn. The repository contains no Wikimedia data except
six trimmed example events (user names replaced) used as test fixtures.
