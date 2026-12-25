import json
import logging
import threading
from datetime import UTC, datetime
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer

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


def test_a_page_about_clickhouse_is_logged_now_and_stored_later(monkeypatch, caplog):
    """The alert history lives in ClickHouse, so a page about ClickHouse cannot be stored while it lasts."""
    page = {"status": "firing", "alerts": [{
        "status": "firing", "startsAt": "2026-12-25T07:56:00Z", "endsAt": "0001-01-01T00:00:00Z",
        "labels": {"alertname": "FreshnessBudgetBurnFast", "severity": "page"}, "annotations": {"summary": "stale"}}]}
    stored = []

    def refuse(*_, **__):
        raise RuntimeError("ClickHouse not reachable")

    class Up:
        def insert(self, table, rows, column_names):
            stored.extend(rows)

    server = ThreadingHTTPServer(("127.0.0.1", 0), slo_exporter.make_handler(None))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def post():
        http = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        http.request("POST", "/alerts", json.dumps(page))
        answer = http.getresponse()
        return answer.status, json.loads(answer.read())

    try:
        with caplog.at_level(logging.WARNING):
            monkeypatch.setattr(slo_exporter.db, "client", refuse)
            assert post()[0] == 503  # Alertmanager tries again after a 5xx
            assert "firing FreshnessBudgetBurnFast (page): stale" in caplog.text
            assert stored == []
            monkeypatch.setattr(slo_exporter.db, "client", lambda *_, **__: Up())
            assert post() == (200, {"stored": 1})
        assert stored[0][5] == datetime(2026, 12, 25, 7, 56, tzinfo=UTC)  # starts_at keeps the real time
    finally:
        server.shutdown()
        server.server_close()
