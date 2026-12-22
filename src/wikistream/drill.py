"""Outage drill: take the Flink task manager away, watch the SLO alert fire, follow the
runbook to recover, and prove that no event was lost or counted twice.

Run with `make drill`. It runs in the app container with the Docker socket mounted, so it
can stop and start the task manager the way an operator would.

Timeline recorded (UTC):
  stopped           task manager stopped (the induced failure)
  freshness_bad     the freshness probe first sees data older than the threshold
  alert_firing      Prometheus fires FreshnessBudgetBurnFast (severity page)
  notified          Alertmanager's notification reaches the webhook
  restarted         runbook step: task manager started again
  job_running       Flink job RUNNING with every task running (restored from a checkpoint)
  fresh_again       the freshness probe is back under the threshold
  alert_resolved    the alert is no longer firing
Then completeness is checked for every minute of the outage: distinct events ingested vs
events served (on-time windows plus late corrections), and re-emitted windows are counted.
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from . import db, slo
from .config import Settings

log = logging.getLogger(__name__)

ALERT = "FreshnessBudgetBurnFast"
JOB_NAME = "wiki-recentchange-windows"


def now() -> datetime:
    return datetime.now(UTC)


class Docker:
    """The two Docker Engine API calls the drill needs, over the mounted socket."""

    def __init__(self, socket: str = "/var/run/docker.sock") -> None:
        self.http = httpx.Client(transport=httpx.HTTPTransport(uds=socket), base_url="http://docker", timeout=60)

    def stop(self, container: str) -> None:
        r = self.http.post(f"/containers/{container}/stop", params={"t": 10})
        if r.status_code not in (204, 304):
            r.raise_for_status()

    def kill(self, container: str) -> None:
        r = self.http.post(f"/containers/{container}/kill", params={"signal": "SIGKILL"})
        if r.status_code not in (204, 304):
            r.raise_for_status()

    def start(self, container: str) -> None:
        r = self.http.post(f"/containers/{container}/start")
        if r.status_code not in (204, 304):
            r.raise_for_status()


class Probe:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.http = httpx.Client(timeout=10)
        self.slo_url = os.environ.get("SLO_URL", "http://slo:8000")

    def data_age(self) -> float | None:
        try:
            return self.http.get(f"{self.slo_url}/sli").json().get("data_age_s")
        except httpx.HTTPError:
            return None

    def alert_firing(self, name: str = ALERT) -> bool:
        q = f'ALERTS{{alertname="{name}",alertstate="firing"}}'
        r = self.http.get(f"{self.s.prometheus_url}/api/v1/query", params={"query": q})
        return bool(r.json()["data"]["result"])

    def job(self) -> dict | None:
        try:
            jobs = self.http.get(f"{self.s.flink_rest_url}/jobs/overview").json()["jobs"]
        except (httpx.HTTPError, KeyError):
            return None
        active = [j for j in jobs if j["name"] == JOB_NAME and j["state"] not in ("CANCELED", "FAILED", "FINISHED")]
        return active[0] if active else None

    def job_fully_running(self) -> bool:
        job = self.job()
        if not job or job["state"] != "RUNNING":
            return False
        detail = self.http.get(f"{self.s.flink_rest_url}/jobs/{job['jid']}").json()
        return all(v["status"] == "RUNNING" for v in detail["vertices"])

    def restored_checkpoint(self) -> dict:
        job = self.job()
        if not job:
            return {}
        cp = self.http.get(f"{self.s.flink_rest_url}/jobs/{job['jid']}/checkpoints").json()
        restored = (cp.get("latest") or {}).get("restored") or {}
        return {"checkpoint_id": restored.get("id"),
                "restore_timestamp": restored.get("restore_timestamp"),
                "is_savepoint": restored.get("is_savepoint"),
                "checkpoints_completed": cp.get("counts", {}).get("completed")}

    def range(self, query: str, start: datetime, end: datetime, step: int = 15) -> list[tuple[float, float]]:
        r = self.http.get(f"{self.s.prometheus_url}/api/v1/query_range",
                          params={"query": query, "start": start.timestamp(), "end": end.timestamp(), "step": step})
        result = r.json()["data"]["result"]
        return [(float(t), float(v)) for t, v in result[0]["values"]] if result else []


def wait_for_window_emission(settings: Settings, timeout_s: float = 120) -> None:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": "wikistream-drill"})
    topic = settings.topics.windows
    partitions = list(consumer.list_topics(topic, timeout=10).topics[topic].partitions)

    def end_offsets() -> int:
        return sum(consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=5)[1] for p in partitions)

    start, deadline = end_offsets(), time.time() + timeout_s
    while time.time() < deadline and end_offsets() == start:
        time.sleep(0.05)
    consumer.close()


def wait_for(label: str, condition, timeout_s: float, every_s: float = 5.0) -> datetime | None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if condition():
            log.info("%s at %s", label, now().isoformat(timespec="seconds"))
            return now()
        time.sleep(every_s)
    log.warning("%s: not seen within %.0f s", label, timeout_s)
    return None


MINUTES_SQL = """
SELECT r.minute, r.expected, ifNull(c.served, 0) AS served, ifNull(e.emissions, 0) AS emissions,
       ifNull(e.windows, 0) AS windows
FROM (SELECT toStartOfMinute(event_time) AS minute, uniqExact(event_id) AS expected
      FROM wiki.recentchange_raw
      WHERE event_time >= {a:DateTime64(3,'UTC')} AND event_time < {b:DateTime64(3,'UTC')}
      GROUP BY minute) AS r
LEFT JOIN (SELECT minute, sum(events) AS served FROM wiki.edits_per_minute_corrected
           WHERE minute >= {a:DateTime64(3,'UTC')} AND minute < {b:DateTime64(3,'UTC')}
           GROUP BY minute) AS c USING (minute)
LEFT JOIN (SELECT window_start AS minute, count() AS emissions, uniqExact(wiki) AS windows
           FROM wiki.window_emissions
           WHERE window_start >= {a:DateTime64(3,'UTC')} AND window_start < {b:DateTime64(3,'UTC')}
           GROUP BY minute) AS e USING (minute)
ORDER BY r.minute
"""


def run(outage_s: float = 240, out_dir: Path = Path("docs/results"), settings: Settings | None = None,
        mode: str = "stop") -> dict:
    """mode "stop": graceful stop for outage_s, the alert must fire and resolve.
    mode "kill": SIGKILL a few seconds after a window was emitted (so the last checkpoint is
    older than the emission and Flink must re-emit it), restart after outage_s; the test is
    that re-emitted windows do not add up. Too short for the page alert, which is not required."""
    settings = settings or Settings()
    container = os.environ.get("DRILL_CONTAINER", "wikistream-taskmanager-1")
    docker, probe = Docker(), Probe(settings)
    t: dict[str, datetime | None] = {}

    if not probe.job_fully_running():
        raise SystemExit("drill needs the Flink job RUNNING first (make up, then wait a minute)")
    if probe.alert_firing():
        raise SystemExit(f"{ALERT} is already firing; wait for it to resolve before a drill")
    age = probe.data_age()
    log.info("pre-check: data age %.0f s, job running, no alert", age or -1)

    # 1. The failure.
    def bad() -> bool:
        a = probe.data_age()
        return a is not None and a > slo.FRESHNESS_THRESHOLD_S

    if mode == "kill":
        # Kill the moment Flink writes the next batch of windows to Kafka: the last completed
        # checkpoint is then older than the emission, so after the restore Flink must emit
        # those windows again, and the serving table must not add them up.
        wait_for_window_emission(settings)
        docker.kill(container)
        t["stopped"] = now()
        log.info("killed %s at %s", container, t["stopped"].isoformat(timespec="seconds"))
        time.sleep(outage_s)
        t["freshness_bad"] = t["alert_firing"] = None
    else:
        docker.stop(container)
        t["stopped"] = now()
        log.info("stopped %s at %s", container, t["stopped"].isoformat(timespec="seconds"))
        t["freshness_bad"] = wait_for("freshness bad", bad, timeout_s=600)
        t["alert_firing"] = wait_for(f"{ALERT} firing", probe.alert_firing, timeout_s=900)
        # Keep the outage for at least outage_s, as an on-call engineer would take that long to act.
        remaining = outage_s - (now() - t["stopped"]).total_seconds()
        if remaining > 0:
            time.sleep(remaining)

    # 2. The runbook (docs/runbook.md#flink): the job is RESTARTING with no free slots, so
    #    bring the task manager back; Flink restores state and Kafka offsets from the last
    #    completed checkpoint and reprocesses from there.
    docker.start(container)
    t["restarted"] = now()
    log.info("runbook: started %s at %s", container, t["restarted"].isoformat(timespec="seconds"))
    t["job_running"] = wait_for("job running", probe.job_fully_running, timeout_s=600)
    t["fresh_again"] = wait_for("freshness good",
                                lambda: (a := probe.data_age()) is not None and a <= slo.FRESHNESS_THRESHOLD_S,
                                timeout_s=900)
    t["alert_resolved"] = (wait_for(f"{ALERT} resolved", lambda: not probe.alert_firing(), timeout_s=1200)
                           if mode == "stop" else None)
    restored = probe.restored_checkpoint()

    # 3. Verify: every minute around the outage served exactly what was ingested.
    first = (t["stopped"] - timedelta(minutes=2)).replace(second=0, microsecond=0)
    last = (t["fresh_again"] or now()).replace(second=0, microsecond=0)
    settle = last + timedelta(minutes=1, seconds=slo.COMPLETENESS_DELAY_S)
    if (wait := (settle - now()).total_seconds()) > 0:
        log.info("waiting %.0f s for the late path to settle before checking completeness", wait)
        time.sleep(wait)
    ch = db.client(settings)
    rows = ch.query(MINUTES_SQL, parameters={"a": first, "b": last + timedelta(minutes=1)}).result_rows
    minutes = [{"minute": m, "expected": int(e), "served": int(s), "window_rows_emitted": int(em),
                "windows": int(w)} for m, e, s, em, w in rows]
    expected = sum(m["expected"] for m in minutes)
    served = sum(m["served"] for m in minutes)
    reemitted = sum(max(m["window_rows_emitted"] - m["windows"], 0) for m in minutes)
    alerts = ch.query("SELECT received_at, status, alertname, severity FROM ops.alert_events "
                      "WHERE received_at >= {a:DateTime64(3,'UTC')} ORDER BY received_at",
                      parameters={"a": t["stopped"]}).result_rows
    notified = next((r[0] for r in alerts if r[1] == "firing" and r[2] == ALERT), None)
    # ClickHouse returns naive datetimes for DateTime64(3, 'UTC') columns: they are UTC.
    t["notified"] = notified.replace(tzinfo=UTC) if notified and notified.tzinfo is None else notified

    def secs(a: str, b: str) -> float | None:
        return round((t[b] - t[a]).total_seconds(), 1) if t.get(a) and t.get(b) else None

    result = {
        "drill": f"flink task manager outage ({mode})",
        "passed": bool((mode == "kill" or (t["alert_firing"] and t["alert_resolved"]))
                       and expected == served and expected > 0),
        "timeline": {k: v for k, v in t.items()},
        "durations_s": {
            "outage (stopped to restarted)": secs("stopped", "restarted"),
            "detection (stopped to alert firing)": secs("stopped", "alert_firing"),
            "stopped to notification": secs("stopped", "notified"),
            "recovery (restarted to job running)": secs("restarted", "job_running"),
            "catch-up (restarted to fresh again)": secs("restarted", "fresh_again"),
            "alert duration (firing to resolved)": secs("alert_firing", "alert_resolved"),
        },
        "restored_from": restored,
        "completeness": {"minutes": len(minutes), "expected_distinct_events": expected,
                         "served_events": served, "lost": expected - served if expected > served else 0,
                         "double_counted": served - expected if served > expected else 0,
                         "window_rows_reemitted_after_restore": reemitted},
        "per_minute": minutes,
        "alert_notifications": [{"at": r[0], "status": r[1], "alert": r[2], "severity": r[3]} for r in alerts],
    }
    write_outputs(result, probe, out_dir)
    return result


def write_outputs(result: dict, probe: Probe, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = result["timeline"]["stopped"].strftime("%Y%m%dT%H%M")
    if "kill" in result["drill"]:
        stamp = f"kill_{stamp}"
    (out_dir / f"drill_{stamp}.json").write_text(json.dumps(result, indent=2, default=str))
    plot(result["timeline"], probe, out_dir / f"drill_{stamp}.png")


def replot(json_path: Path, settings: Settings | None = None) -> Path:
    """Redraw a drill chart from its JSON (Prometheus must still hold the range)."""
    timeline = json.loads(json_path.read_text())["timeline"]
    parsed = {k: datetime.fromisoformat(v) if v else None for k, v in timeline.items()}
    out = json_path.with_suffix(".png")
    plot(parsed, Probe(settings or Settings()), out)
    return out


def plot(tl: dict, probe: Probe, out: Path) -> None:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    start, end = tl["stopped"] - timedelta(minutes=5), (tl.get("alert_resolved") or now()) + timedelta(minutes=2)
    age = probe.range("max(wikistream_slo_freshness_data_age_seconds)", start, end)
    burn_long = probe.range("slo:freshness:error_ratio_rate10m / 0.01", start, end)
    burn_short = probe.range("slo:freshness:error_ratio_rate1m / 0.01", start, end)
    t0 = tl["stopped"].timestamp()

    def xs(series):
        return [(x - t0) / 60 for x, _ in series]

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
    if age:
        ax1.plot(xs(age), [y for _, y in age], color="#1f6feb", label="data age")
    ax1.axhline(slo.FRESHNESS_THRESHOLD_S, color="#cf222e", linestyle="--", label="threshold 150 s")
    ax1.set_ylabel("data age (s)")
    ax1.legend(loc="upper left")
    if burn_long:
        ax2.plot(xs(burn_long), [y for _, y in burn_long], color="#8250df", label="10 min window")
    if burn_short:
        ax2.plot(xs(burn_short), [y for _, y in burn_short], color="#bf8700", label="1 min window")
    ax2.axhline(14.4, color="#cf222e", linestyle="--", label="page when both > 14.4x")
    ax2.set_ylabel("burn rate")
    ax2.set_xlabel("minutes since the task manager was stopped")
    ax2.legend(loc="upper left")
    for key, label in [("alert_firing", "alert fires"), ("restarted", "runbook: restart"),
                       ("alert_resolved", "alert resolves")]:
        if tl.get(key):
            x = (tl[key].timestamp() - t0) / 60
            for ax in (ax1, ax2):
                ax.axvline(x, color="#57606a", linestyle=":")
            ax1.annotate(label, (x, ax1.get_ylim()[1] * 0.92), rotation=90, fontsize=8, ha="right")
    fig.suptitle("Outage drill: freshness SLO and multiwindow burn-rate alert")
    fig.tight_layout()
    fig.savefig(out, dpi=110)
