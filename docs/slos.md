# Service level objectives

The service is the per-minute edit counts in ClickHouse (`wiki.edits_per_minute_corrected`):
how many changes each Wikimedia wiki received in each minute. Its users care about two
things: the numbers are recent, and the numbers are right.

| SLO | SLI (good events / valid events) | Objective | Budget (30 days) |
|---|---|---|---|
| Freshness | probes (every 15 s) where the newest served minute ended at most 150 s ago / all probes | 99% | 7 h 12 min of stale data |
| Completeness | events counted in their minute / distinct events ingested for that minute, scored 5 min after the minute ends | 99.9% | 1 in 1,000 events |

## Why these thresholds

- **150 s freshness.** A one-minute window can only close once the watermark passes its
  end, and the watermark trails the newest event by 30 s (the out-of-order bound). ClickHouse
  then reads the window from Kafka within a few seconds. In the measured 20-minute run the
  newest row was 58 to 88 s old at every probe; 150 s leaves room for a slow checkpoint or a
  consumer rebalance without paging anyone.
- **Completeness scored after 5 minutes.** Late events (behind the watermark) reach the
  serving view through the late topic. Scoring a minute before they can arrive would count
  correct data as missing.
- **Over-counting is bad too.** A minute that serves more events than were ingested (double
  counting after a replay) scores the excess as bad events (`slo.completeness`).
- **A table nobody can read is stale.** When ClickHouse does not answer, the probe counts as bad.
  Otherwise a full outage of the serving store would leave no probes, and no page.
  The alert history is in ClickHouse too. During such an outage the page is in Prometheus,
  Alertmanager and the log of `slo`, and reaches `ops.alert_events` once ClickHouse is back.
- **No data is not stale data.** Before the first window exists the freshness probe records
  nothing, so a fresh install does not burn budget.

## Alerting: multiwindow, multi-burn-rate

Burn rate = error ratio / (1 - objective). A burn rate of 1 uses exactly the whole budget in
30 days. Each alert needs both a long window (is it significant?) and a short window (is it
still happening?), so it fires fast on big incidents and resolves soon after recovery
(Google SRE workbook, "Alerting on SLOs").

| Profile | Long / short window | Burn rate | Budget spent when it fires | Severity |
|---|---|---|---|---|
| production | 1 h / 5 min | 14.4 | 2% | page |
| production | 6 h / 30 min | 6 | 5% | page |
| production | 3 days / 6 h | 1 | 10% | ticket |
| demo | 10 min / 1 min | 14.4 | (the 1 h rule compressed 6x) | page |
| demo | 1 h / 5 min | 6 | (the 6 h rule compressed 6x) | ticket |

Both profiles are loaded (`prometheus/rules/`). The demo profile exists so a drill on a
laptop fires in minutes; the production profile is what a real deployment would page on.
The error ratios are recording rules (`slo:<slo>:error_ratio_rate<window>`), so each alert
expression stays one line and the dashboards use the same numbers.

## Cause alerts

SLO alerts say users are affected; `prometheus/rules/pipeline.yml` says where to look:
`IngestStalled`, `SloProbesMissing`, `DeadLetterRateHigh`, `FlinkJobNotRunning`. They are tickets and are never
inhibited. Only the slow-burn SLO ticket is inhibited while the fast-burn page for the same
SLO is firing, since it adds nothing.
