"""SLI probes as OpenTelemetry metrics, plus the Alertmanager webhook.

Every PROBE_INTERVAL_S the exporter
  - measures freshness (age of the newest per-minute row) and counts a good or bad probe,
  - scores every minute that closed COMPLETENESS_DELAY_S ago (expected vs counted events).
Prometheus computes error ratios and burn rates from these counters (prometheus/rules).
Alertmanager posts notifications to /alerts; they are logged and stored in ops.alert_events.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from opentelemetry import metrics, trace
from opentelemetry.metrics import Observation

from . import db, slo
from .config import Settings

log = logging.getLogger(__name__)
meter = metrics.get_meter("wikistream.slo")
tracer = trace.get_tracer("wikistream.slo")

_fresh = meter.create_counter("wikistream.slo.freshness.probes", unit="{probe}",
                              description="Freshness probes by result (good/bad)")
_complete = meter.create_counter("wikistream.slo.completeness.events", unit="{event}",
                                 description="Completeness SLI events by result (good/bad)")
_late = meter.create_counter("wikistream.slo.late_events", unit="{event}",
                             description="Events folded in from the late path, per scored minute")

STATE: dict = {"data_age_s": None, "completeness_ratio": None, "last_minute": None, "probes": 0}


def _gauge(key):
    def callback(_options):
        value = STATE.get(key)
        if value is not None:
            yield Observation(float(value))
    return callback


meter.create_observable_gauge("wikistream.slo.freshness.data_age", callbacks=[_gauge("data_age_s")], unit="s",
                              description="Seconds since the newest served window ended")
meter.create_observable_gauge("wikistream.slo.completeness.ratio", callbacks=[_gauge("completeness_ratio")],
                              description="Counted / expected events for the newest scored minute")


def _unreadable() -> None:
    """ClickHouse does not answer, so nobody can read the numbers. That is a bad probe, not a
    missing one: without it the error ratio falls to 0 and the page never fires."""
    STATE["data_age_s"] = None
    _fresh.add(1, {"slo": "freshness", "result": "bad"})


def probe_freshness(ch) -> None:
    with tracer.start_as_current_span("slo.probe.freshness") as span:
        try:
            newest_end, windows = ch.query(slo.FRESHNESS_SQL).result_rows[0]
        except Exception:
            span.set_attribute("slo.good", False)
            _unreadable()
            raise
        age = slo.data_age_s(newest_end, windows)
        STATE["data_age_s"] = age
        good = slo.freshness_good(age)
        span.set_attribute("slo.data_age_s", -1.0 if age is None else age)
        if good is None:
            return
        span.set_attribute("slo.good", good)
        _fresh.add(1, {"slo": "freshness", "result": "good" if good else "bad"})


def score_minutes(ch) -> None:
    now = datetime.now(UTC)
    for minute in slo.eligible_minutes(STATE["last_minute"], now):
        with tracer.start_as_current_span("slo.score.completeness") as span:
            expected, on_time, late = ch.query(slo.COMPLETENESS_SQL, parameters={"minute": minute}).result_rows[0]
            counted = int(on_time or 0) + int(late or 0)
            good, total = slo.completeness(int(expected or 0), counted)
            span.set_attribute("slo.minute", minute.isoformat())
            span.set_attribute("slo.expected", int(expected or 0))
            span.set_attribute("slo.counted", counted)
            if total:
                _complete.add(good, {"slo": "completeness", "result": "good"})
                _complete.add(total - good, {"slo": "completeness", "result": "bad"})
                _late.add(int(late or 0))
                STATE["completeness_ratio"] = counted / total
            STATE["last_minute"] = minute


def probe_once(settings: Settings, ch=None):
    """One round of probes. Returns the client to use next, or None to connect again."""
    try:
        if ch is None:
            try:
                ch = db.client(settings, attempts=1)
            except RuntimeError:  # also when ClickHouse was already down as the exporter started
                _unreadable()
                raise
        probe_freshness(ch)
        score_minutes(ch)
        STATE["probes"] += 1
        return ch
    except Exception:  # noqa: BLE001 - a failed probe must not kill the exporter
        log.exception("probe failed")
        return None


def probe_loop(settings: Settings) -> None:
    ch = None
    while True:
        started = time.monotonic()
        ch = probe_once(settings, ch)
        time.sleep(max(0.0, slo.PROBE_INTERVAL_S - (time.monotonic() - started)))


def store_alerts(ch, payload: dict) -> int:
    rows = []
    for alert in payload.get("alerts", []):
        labels, ann = alert.get("labels", {}), alert.get("annotations", {})
        ends = alert.get("endsAt")
        ends_dt = None
        if ends and not ends.startswith("0001"):
            ends_dt = datetime.fromisoformat(ends.replace("Z", "+00:00"))
        rows.append([
            datetime.now(UTC), alert.get("status", ""), labels.get("alertname", ""),
            labels.get("severity", ""), labels.get("slo", ""),
            datetime.fromisoformat(alert["startsAt"].replace("Z", "+00:00")), ends_dt,
            ann.get("summary", ""), alert.get("fingerprint", ""),
        ])
    if rows:
        ch.insert("ops.alert_events", rows, column_names=[
            "received_at", "status", "alertname", "severity", "slo", "starts_at", "ends_at", "summary", "fingerprint"])
    return len(rows)


def make_handler(settings: Settings):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code: int, body: dict) -> None:
            data = json.dumps(body, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            if self.path in ("/healthz", "/sli"):
                self._send(200, STATE)
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):  # noqa: N802
            if self.path != "/alerts":
                self._send(404, {"error": "not found"})
                return
            length = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(length) or b"{}")
            # First the log: while ClickHouse is down it is the only place that has the page.
            for alert in payload.get("alerts", []):
                labels = alert.get("labels", {})
                log.warning("%s %s (%s): %s", alert.get("status"), labels.get("alertname"), labels.get("severity"),
                            alert.get("annotations", {}).get("summary", ""))
            try:
                n = store_alerts(db.client(settings, attempts=1), payload)
            except Exception as exc:  # noqa: BLE001 - Alertmanager sends it again after any 5xx
                log.error("notification not stored, Alertmanager will send it again: %s", exc)
                self._send(503, {"error": "not stored"})
                return
            log.info("alertmanager: %s %s (%d alerts)", payload.get("status"),
                     payload.get("groupLabels", {}), n)
            self._send(200, {"stored": n})

        def log_message(self, *args):  # silence per-request logs
            return

    return Handler


def serve(port: int = 8000, settings: Settings | None = None) -> None:
    settings = settings or Settings()
    threading.Thread(target=probe_loop, args=(settings,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", port), make_handler(settings)).serve_forever()  # noqa: S104
