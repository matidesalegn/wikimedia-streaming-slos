"""Acceptance scenario: send a planned set of events through the running pipeline and
check what the serving tables show.

All events belong to a made-up wiki ('acceptancewiki') and one target minute M, so they
never mix with real traffic. The main stream (live or synthetic) keeps the watermark
moving; the scenario only adds its own events at planned wall-clock times.

  M+5s .. M+9s   5 events, on time                                  -> counted in M
  M+12s          copies of 2 of them (same event id)                -> not counted again
  M+20s          1 event without meta.id                            -> dead-letter topic
  M+75s          1 event stamped M+50s, i.e. 25 s out of order      -> still counted in M
  M+150s         1 event stamped M+30s, i.e. 120 s late             -> late topic, folded into M
  M+152s         a copy of that late event                          -> not counted again

Expected: on-time window M = 6, late = 1, served (corrected) M = 7, raw copies = 10 with
7 distinct ids, 1 dead letter, completeness for M = 7 / 7.
"""

from __future__ import annotations

import copy
import logging
import time
import uuid
from datetime import UTC, datetime, timedelta

from . import db, ingest
from .config import SCHEMA_DIR, Settings
from .producer import RecordProducer
from .registry import load_schema
from .synthetic import iso_ms

log = logging.getLogger(__name__)
WIKI = "acceptancewiki"
SERVER = "acceptance.example.org"


def _event(run: str, n: int, event_time: datetime) -> dict:
    ms = int(event_time.timestamp() * 1000)
    return {
        "$schema": "/mediawiki/recentchange/1.0.0",
        "meta": {"id": str(uuid.uuid4()), "dt": iso_ms(ms), "domain": SERVER, "stream": "mediawiki.recentchange"},
        "type": "edit", "namespace": 0, "title": f"Acceptance {run} #{n}", "timestamp": ms // 1000,
        "user": f"Acceptance{n % 3}", "bot": False, "wiki": WIKI, "server_name": SERVER,
        "length": {"old": 100, "new": 100 + n}, "revision": {"old": n, "new": n + 1},
    }


def plan(minute: datetime, run: str) -> list[tuple[float, str, dict]]:
    """(send offset from M in seconds, label, raw event)."""
    s = timedelta(seconds=1)
    on_time = [_event(run, i, minute + (5 + i) * s) for i in range(5)]
    invalid = _event(run, 90, minute + 20 * s)
    del invalid["meta"]["id"]
    out_of_order = _event(run, 6, minute + 50 * s)
    late = _event(run, 7, minute + 30 * s)
    steps = [(5.0 + i, "on_time", e) for i, e in enumerate(on_time)]
    steps += [(12.0, "duplicate", copy.deepcopy(on_time[0])), (12.5, "duplicate", copy.deepcopy(on_time[1]))]
    steps += [(20.0, "invalid", invalid), (75.0, "out_of_order", out_of_order)]
    steps += [(150.0, "late", late), (152.0, "duplicate_late", copy.deepcopy(late))]
    return steps


EXPECTED = {"on_time": 6, "late": 1, "served": 7, "raw_copies": 10, "raw_distinct": 7, "dead_letters": 1}

CHECK_SQL = """
WITH {wiki:String} AS w, {m:DateTime64(3,'UTC')} AS m
SELECT
  (SELECT sum(events) FROM wiki.edits_per_minute FINAL WHERE wiki = w AND window_start = m),
  (SELECT count() FROM wiki.recentchange_late FINAL WHERE wiki = w AND toStartOfMinute(event_time) = m),
  (SELECT sum(events) FROM wiki.edits_per_minute_corrected WHERE wiki = w AND minute = m),
  (SELECT count() FROM wiki.recentchange_raw WHERE wiki = w AND toStartOfMinute(event_time) = m),
  (SELECT uniqExact(event_id) FROM wiki.recentchange_raw WHERE wiki = w AND toStartOfMinute(event_time) = m),
  (SELECT count() FROM wiki.recentchange_dlq WHERE position(raw, {run:String}) > 0),
  (SELECT count() FROM wiki.window_emissions WHERE wiki = w AND window_start = m)
"""


def observe(ch, minute: datetime, run: str) -> dict:
    row = ch.query(CHECK_SQL, parameters={"wiki": WIKI, "m": minute, "run": run}).result_rows[0]
    keys = ["on_time", "late", "served", "raw_copies", "raw_distinct", "dead_letters", "window_emissions"]
    return {k: int(v or 0) for k, v in zip(keys, row, strict=True)}


def run(timeout_s: float = 420, settings: Settings | None = None) -> dict:
    settings = settings or Settings()
    producer = RecordProducer(settings, load_schema(SCHEMA_DIR / f"{settings.value_subject}.avsc"))
    run_id = uuid.uuid4().hex[:12]
    now = datetime.now(UTC)
    minute = (now + timedelta(seconds=70)).replace(second=0, microsecond=0)
    steps = plan(minute, run_id)
    log.info("scenario %s: target minute %s, %d events", run_id, minute.isoformat(), len(steps))
    sent = []
    for offset, label, raw in steps:
        wait = (minute + timedelta(seconds=offset) - datetime.now(UTC)).total_seconds()
        if wait > 0:
            time.sleep(wait)
        outcome = ingest.process((label, None, raw), producer, "scenario")
        producer.flush(10)
        sent.append({"at": datetime.now(UTC).isoformat(), "label": label, "outcome": outcome})
        log.info("sent %-14s -> %s", label, outcome)

    ch = db.client(settings)
    deadline = time.time() + max(timeout_s - (datetime.now(UTC) - now).total_seconds(), 60)
    seen = observe(ch, minute, run_id)
    while time.time() < deadline:
        seen = observe(ch, minute, run_id)
        if all(seen[k] == v for k, v in EXPECTED.items()):
            break
        time.sleep(5)
    checks = {k: {"expected": v, "seen": seen[k], "ok": seen[k] == v} for k, v in EXPECTED.items()}
    return {
        "run_id": run_id,
        "minute": minute,
        "passed": all(c["ok"] for c in checks.values()),
        "checks": checks,
        "window_emissions": seen["window_emissions"],
        "finished_at": datetime.now(UTC),
        "sent": sent,
    }
