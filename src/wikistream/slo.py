"""SLO definitions, SLI queries and the error-budget arithmetic.

Two service level objectives for the serving tables in ClickHouse:

Freshness   99% of probes (one every 15 s) find the newest per-minute row at most
            FRESHNESS_THRESHOLD_S seconds past its window end.
Completeness 99.9% of distinct events ingested for a minute are counted in that minute's
            served numbers (on-time windows plus late corrections), checked once per minute
            COMPLETENESS_DELAY_S after the minute closes.

Burn rate = observed error ratio / error budget (1 - objective). A burn rate of 1 spends
the whole budget in exactly the SLO period; 14.4 spends 2% of a 30-day budget in one hour.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

FRESHNESS_THRESHOLD_S = 150.0
FRESHNESS_OBJECTIVE = 0.99
COMPLETENESS_OBJECTIVE = 0.999
COMPLETENESS_DELAY_S = 300
PROBE_INTERVAL_S = 15.0


@dataclass(frozen=True)
class BurnRateWindow:
    """One multi-window, multi-burn-rate alert condition (Google SRE workbook, chapter 5)."""

    long_window: str
    short_window: str
    burn_rate: float
    severity: str

    def budget_spent(self, slo_period: timedelta, long_window: timedelta) -> float:
        """Share of the period's error budget spent if the condition holds for the long window."""
        return self.burn_rate * long_window / slo_period


# Production windows for a 30-day SLO, and the same shape compressed for the local demo,
# where an incident has to fire within minutes, not hours.
PRODUCTION = [
    BurnRateWindow("1h", "5m", 14.4, "page"),
    BurnRateWindow("6h", "30m", 6.0, "page"),
    BurnRateWindow("3d", "6h", 1.0, "ticket"),
]
DEMO = [
    BurnRateWindow("10m", "1m", 14.4, "page"),
    BurnRateWindow("1h", "5m", 6.0, "ticket"),
]


def error_budget(objective: float) -> float:
    return 1.0 - objective


def burn_rate(bad: float, total: float, objective: float) -> float:
    if total <= 0:
        return 0.0
    return (bad / total) / error_budget(objective)


def freshness_good(data_age_s: float | None, threshold_s: float = FRESHNESS_THRESHOLD_S) -> bool | None:
    """None when there is no data yet (no SLI event: a pipeline that has not started is not stale)."""
    if data_age_s is None:
        return None
    return data_age_s <= threshold_s


def completeness(expected: int, counted: int) -> tuple[int, int]:
    """(good, total) SLI events for one minute. Over-counting is a defect too, so a minute
    that counts more events than were ingested scores the excess as bad."""
    if expected <= 0:
        return 0, 0
    good = min(counted, expected) - max(0, counted - expected)
    return max(good, 0), expected


def floor_minute(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)


def eligible_minutes(last_done: datetime | None, now: datetime, delay_s: int = COMPLETENESS_DELAY_S,
                     max_backlog: int = 60) -> list[datetime]:
    """Minutes whose end is at least delay_s ago and that were not scored yet."""
    newest = floor_minute(now - timedelta(seconds=delay_s)) - timedelta(minutes=1)
    if last_done is None:
        return [newest]
    start = last_done + timedelta(minutes=1)
    minutes = []
    t = max(start, newest - timedelta(minutes=max_backlog - 1))
    while t <= newest:
        minutes.append(t)
        t += timedelta(minutes=1)
    return minutes


# No time filter: with one, the table looks empty once an outage outlives it, probes stop being
# scored and the alert resolves on its own.
FRESHNESS_SQL = """
SELECT max(window_end) AS newest_end, count() AS windows
FROM wiki.edits_per_minute
"""

COMPLETENESS_SQL = """
SELECT
  (SELECT uniqExact(event_id) FROM wiki.recentchange_raw
    WHERE toStartOfMinute(event_time) = {minute:DateTime64(3, 'UTC')}) AS expected,
  (SELECT sum(events) FROM wiki.edits_per_minute FINAL
    WHERE window_start = {minute:DateTime64(3, 'UTC')}) AS on_time,
  (SELECT count() FROM wiki.recentchange_late FINAL
    WHERE toStartOfMinute(event_time) = {minute:DateTime64(3, 'UTC')}) AS late
"""


def data_age_s(newest_end: datetime | None, windows: int, now: datetime | None = None) -> float | None:
    if not windows or newest_end is None:
        return None
    now = now or datetime.now(UTC)
    if newest_end.tzinfo is None:
        newest_end = newest_end.replace(tzinfo=UTC)
    return max((now - newest_end).total_seconds(), 0.0)
