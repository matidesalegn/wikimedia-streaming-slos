from datetime import UTC, datetime, timedelta

import pytest

from wikistream import slo


def test_burn_rate():
    assert slo.burn_rate(bad=1, total=100, objective=0.99) == pytest.approx(1.0)
    assert slo.burn_rate(bad=144, total=1000, objective=0.99) == pytest.approx(14.4)
    assert slo.burn_rate(bad=0, total=0, objective=0.99) == 0.0


def test_burn_rate_windows_match_the_sre_workbook():
    page_1h = slo.PRODUCTION[0]
    assert page_1h.budget_spent(timedelta(days=30), timedelta(hours=1)) == pytest.approx(0.02)
    assert slo.PRODUCTION[1].budget_spent(timedelta(days=30), timedelta(hours=6)) == pytest.approx(0.05)
    assert slo.PRODUCTION[2].budget_spent(timedelta(days=30), timedelta(days=3)) == pytest.approx(0.10)


def test_completeness_penalises_over_counting():
    assert slo.completeness(100, 100) == (100, 100)
    assert slo.completeness(100, 97) == (97, 100)
    assert slo.completeness(100, 105) == (95, 100)  # double counting is a defect, not a bonus
    assert slo.completeness(0, 5) == (0, 0)


def test_freshness():
    assert slo.freshness_good(None) is None  # no data yet: no SLI event
    assert slo.freshness_good(149.9) is True and slo.freshness_good(150.1) is False
    now = datetime(2026, 12, 21, 20, 0, 0, tzinfo=UTC)
    assert slo.data_age_s(now - timedelta(seconds=40), 3, now) == 40
    assert slo.data_age_s(None, 0, now) is None
    assert slo.data_age_s(datetime(2026, 12, 21, 19, 59, 0), 1, now) == 60  # naive means UTC


def test_eligible_minutes():
    now = datetime(2026, 12, 21, 20, 10, 30, tzinfo=UTC)
    first = slo.eligible_minutes(None, now, delay_s=300)
    assert first == [datetime(2026, 12, 21, 20, 4, tzinfo=UTC)]  # 20:04-20:05 closed 330 s ago
    later = slo.eligible_minutes(first[0], now + timedelta(minutes=3), delay_s=300)
    assert later == [datetime(2026, 12, 21, 20, m, tzinfo=UTC) for m in (5, 6, 7)]
    assert slo.eligible_minutes(later[-1], now + timedelta(minutes=3), delay_s=300) == []


def test_freshness_is_still_scored_after_a_day_without_data():
    """A time filter would make the table look empty, and "no data yet" is not a bad probe."""
    assert "WHERE" not in slo.FRESHNESS_SQL
