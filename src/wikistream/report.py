"""Measured numbers for the README: throughput, duplicates, late events, dead letters,
latency at each hop, completeness and checkpoint costs, over the last N settled minutes."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from . import db, slo
from .config import Settings

SQL = {
    "ingest": """
        SELECT count() AS copies, uniqExact(event_id) AS distinct_events,
               countIf(fault = 'duplicate') AS injected_duplicates, countIf(fault = 'replay') AS replayed,
               countIf(fault = 'out_of_order') AS out_of_order, countIf(fault = 'late') AS injected_late,
               quantilesExactIf(0.5, 0.95, 0.99)(
                   dateDiff('millisecond', event_time, ingested_at), fault = '') AS ingest_lag_ms
        FROM wiki.recentchange_raw
        WHERE event_time >= {a:DateTime64(3,'UTC')} AND event_time < {b:DateTime64(3,'UTC')}""",
    "served": """
        SELECT sum(on_time_events), sum(late_events), sum(events), uniqExact(wiki)
        FROM wiki.edits_per_minute_corrected
        WHERE minute >= {a:DateTime64(3,'UTC')} AND minute < {b:DateTime64(3,'UTC')}""",
    "window_latency": """
        SELECT quantilesExact(0.5, 0.95, 0.99)(dateDiff('millisecond', window_end, first_arrival)),
               max(dateDiff('millisecond', window_end, first_arrival)), count(), sum(emissions - 1)
        FROM (SELECT window_start, wiki, any(window_start) + INTERVAL 1 MINUTE AS window_end,
                     min(arrived_at) AS first_arrival, count() AS emissions
              FROM wiki.window_emissions
              WHERE window_start >= {a:DateTime64(3,'UTC')} AND window_start < {b:DateTime64(3,'UTC')}
              GROUP BY window_start, wiki)""",
    "per_minute": """
        SELECT r.minute, r.expected, ifNull(c.served, 0)
        FROM (SELECT toStartOfMinute(event_time) AS minute, uniqExact(event_id) AS expected
              FROM wiki.recentchange_raw
              WHERE event_time >= {a:DateTime64(3,'UTC')} AND event_time < {b:DateTime64(3,'UTC')}
              GROUP BY minute) AS r
        LEFT JOIN (SELECT minute, sum(events) AS served FROM wiki.edits_per_minute_corrected
                   WHERE minute >= {a:DateTime64(3,'UTC')} AND minute < {b:DateTime64(3,'UTC')}
                   GROUP BY minute) AS c USING (minute)""",
    "late": """
        SELECT count(), quantilesExact(0.5, 0.95)(dateDiff('millisecond', event_time, ingested_at))
        FROM wiki.recentchange_late FINAL
        WHERE event_time >= {a:DateTime64(3,'UTC')} AND event_time < {b:DateTime64(3,'UTC')}""",
    "dlq": """
        SELECT reason, count() FROM wiki.recentchange_dlq
        WHERE received_at >= {a:DateTime64(3,'UTC')} AND received_at < {b:DateTime64(3,'UTC')}
        GROUP BY reason ORDER BY reason""",
    "top_wikis": """
        SELECT wiki, sum(events) AS events FROM wiki.edits_per_minute_corrected
        WHERE minute >= {a:DateTime64(3,'UTC')} AND minute < {b:DateTime64(3,'UTC')}
        GROUP BY wiki ORDER BY events DESC LIMIT 5""",
}


def _prom(settings: Settings, query: str) -> float | None:
    try:
        r = httpx.get(f"{settings.prometheus_url}/api/v1/query", params={"query": query}, timeout=10)
        result = r.json()["data"]["result"]
        return float(result[0]["value"][1]) if result else None
    except (httpx.HTTPError, KeyError, ValueError):
        return None


def _checkpoints(settings: Settings) -> dict:
    try:
        jobs = httpx.get(f"{settings.flink_rest_url}/jobs/overview", timeout=10).json()["jobs"]
        job = next(j for j in jobs if j["state"] == "RUNNING")
        cp = httpx.get(f"{settings.flink_rest_url}/jobs/{job['jid']}/checkpoints", timeout=10).json()
    except (httpx.HTTPError, KeyError, StopIteration):
        return {}
    summary = cp.get("summary", {})
    return {
        "completed": cp.get("counts", {}).get("completed"),
        "failed": cp.get("counts", {}).get("failed"),
        "duration_ms_p50": (summary.get("end_to_end_duration") or {}).get("p50"),
        "duration_ms_max": (summary.get("end_to_end_duration") or {}).get("max"),
        "state_size_bytes_p50": (summary.get("checkpointed_size") or summary.get("state_size") or {}).get("p50"),
    }


def run(minutes: int = 30, out_dir: Path = Path("docs/results"), settings: Settings | None = None) -> dict:
    settings = settings or Settings()
    ch = db.client(settings)
    # Settled minutes only: the late path can still add events for COMPLETENESS_DELAY_S.
    b = (datetime.now(UTC) - timedelta(seconds=slo.COMPLETENESS_DELAY_S + 60)).replace(second=0, microsecond=0)
    a = b - timedelta(minutes=minutes)
    p = {"a": a, "b": b}
    copies, distinct, dup, replayed, ooo, inj_late, lag = ch.query(SQL["ingest"], parameters=p).result_rows[0]
    on_time, late, served, wikis = ch.query(SQL["served"], parameters=p).result_rows[0]
    win_q, win_max, windows, reemitted = ch.query(SQL["window_latency"], parameters=p).result_rows[0]
    late_n, late_q = ch.query(SQL["late"], parameters=p).result_rows[0]
    per_minute = ch.query(SQL["per_minute"], parameters=p).result_rows
    seconds = max(len(per_minute), 1) * 60  # minutes that actually have data
    ack = [_prom(settings, f"histogram_quantile({q}, sum(rate("
                 f"wikistream_producer_delivery_latency_milliseconds_bucket[{minutes}m])) by (le))")
           for q in (0.5, 0.95, 0.99)]
    result = {
        "window": {"from": a, "to": b, "minutes": minutes},
        "throughput": {"distinct_events": int(distinct), "events_per_s": round(int(distinct) / seconds, 1),
                       "records_on_topic": int(copies), "wikis": int(wikis or 0)},
        "duplicates": {"copies_removed": int(copies) - int(distinct), "injected_duplicates": int(dup),
                       "replayed_after_reconnect": int(replayed)},
        "out_of_order_and_late": {"out_of_order_counted_on_time": int(ooo), "injected_late": int(inj_late),
                                  "late_path_events": int(late_n),
                                  "late_by_ms_p50_p95": [int(x) for x in late_q] if late_n else []},
        "dead_letters": dict(ch.query(SQL["dlq"], parameters=p).result_rows),
        "completeness": {"expected": int(distinct), "served_on_time": int(on_time or 0),
                         "served_late": int(late or 0), "served_total": int(served or 0),
                         "minutes_exact": sum(1 for _, e, s in per_minute if int(e) == int(s)),
                         "minutes": len(per_minute)},
        "latency_ms": {"source_to_ingest_p50_p95_p99": [int(x) for x in lag],
                       "produce_to_kafka_ack_p50_p95_p99": [round(x, 1) if x is not None else None for x in ack],
                       "window_end_to_served_p50_p95_p99": [int(x) for x in win_q],
                       "window_end_to_served_max": int(win_max or 0)},
        "windows": {"served": int(windows), "re_emitted": int(reemitted or 0)},
        "freshness_now": {
            "data_age_s": _prom(settings, "max(wikistream_slo_freshness_data_age_seconds)"),
            "probes_good_ratio_30m": _prom(settings, "1 - slo:freshness:error_ratio_rate30m"),
        },
        "checkpoints": _checkpoints(settings),
        "top_wikis": ch.query(SQL["top_wikis"], parameters=p).result_rows,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = b.strftime("%Y%m%dT%H%M")
    (out_dir / f"run_{stamp}.json").write_text(json.dumps(result, indent=2, default=str))
    (out_dir / f"run_{stamp}.md").write_text(markdown(result))
    return result


def markdown(r: dict) -> str:
    t, d, o, c, lat = r["throughput"], r["duplicates"], r["out_of_order_and_late"], r["completeness"], r["latency_ms"]
    cp = r["checkpoints"]
    rows = [
        ("Window", f"{r['window']['from']:%Y-%m-%d %H:%M} to {r['window']['to']:%H:%M} UTC ({c['minutes']} minutes)"),
        ("Distinct events", f"{t['distinct_events']:,} ({t['events_per_s']} a second, {t['wikis']} wikis)"),
        ("Records on the source topic", f"{t['records_on_topic']:,}"),
        ("Copies removed by deduplication",
         f"{d['copies_removed']:,} ({d['injected_duplicates']:,} duplicates, "
         f"{d['replayed_after_reconnect']:,} replayed)"),
        ("Out-of-order (5 to 25 s) counted in their own minute", f"{o['out_of_order_counted_on_time']:,}"),
        ("Late path (injected late: {:,})".format(o["injected_late"]), f"{o['late_path_events']:,}"),
        ("Dead letters", ", ".join(f"{k} {v}" for k, v in r["dead_letters"].items()) or "0"),
        ("Served = ingested", f"{c['served_total']:,} = {c['expected']:,} ({c['served_on_time']:,} on time + "
                              f"{c['served_late']:,} late); {c['minutes_exact']} of {c['minutes']} minutes exact"),
        ("Window end to served in ClickHouse, p50 / p95 / p99",
         " / ".join(f"{x / 1000:.1f} s" for x in lat["window_end_to_served_p50_p95_p99"])),
        ("Produce to Kafka ack, p50 / p95 / p99",
         " / ".join("n/a" if x is None else f"{x:.0f} ms" for x in lat["produce_to_kafka_ack_p50_p95_p99"])),
        ("Windows served / re-emitted", f"{r['windows']['served']:,} / {r['windows']['re_emitted']}"),
        ("Checkpoints", f"{cp.get('completed')} completed, {cp.get('failed')} failed, "
                        f"p50 {cp.get('duration_ms_p50')} ms, max {cp.get('duration_ms_max')} ms, "
                        f"state {((cp.get('state_size_bytes_p50') or 0) / 1e6):.1f} MB"),
    ]
    lines = ["| Measure | Value |", "|---|---|"] + [f"| {k} | {v} |" for k, v in rows]
    return "\n".join(lines) + "\n"

