from datetime import UTC, datetime

import pytest

from wikistream import slo_exporter


class Counter(list):
    def add(self, n, labels):
        self.append(labels["result"])


class Down:
    def query(self, *_, **__):
        raise ConnectionError("clickhouse is not there")


def test_a_probe_that_cannot_read_clickhouse_is_a_bad_probe(monkeypatch):
    """Users cannot read the numbers either, so the outage has to burn the budget."""
    probes = Counter()
    monkeypatch.setattr(slo_exporter, "_fresh", probes)
    with pytest.raises(ConnectionError):
        slo_exporter.probe_freshness(Down())
    assert probes == ["bad"]


def test_probes_go_on_when_clickhouse_is_down_at_the_start(monkeypatch):
    """The first connection may fail too. That is a bad probe, and the next round tries again."""
    probes = Counter()
    monkeypatch.setattr(slo_exporter, "_fresh", probes)
    monkeypatch.setattr(slo_exporter, "score_minutes", lambda ch: None)

    def refuse(*_, **__):
        raise RuntimeError("ClickHouse not reachable")

    class Up:
        def query(self, *_, **__):
            return type("Result", (), {"result_rows": [(datetime.now(UTC), 1)]})

    monkeypatch.setattr(slo_exporter.db, "client", refuse)
    assert slo_exporter.probe_once(None) is None
    monkeypatch.setattr(slo_exporter.db, "client", lambda *_, **__: Up())
    assert isinstance(slo_exporter.probe_once(None), Up)
    assert probes == ["bad", "good"]
