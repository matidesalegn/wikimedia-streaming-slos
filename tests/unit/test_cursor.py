import json

import pytest

from wikistream import ingest, sse
from wikistream.config import Settings
from wikistream.cursor import MAX_AGE_S, CursorFile, DeliveryError


class FakeProducer:
    """Stands in for Kafka: `waiting` events are not acknowledged yet, `errors` were refused."""

    def __init__(self, *_, waiting=0, errors=()):
        self.waiting, self.errors, self.sent = waiting, list(errors), []

    def send(self, record, headers=None):
        self.sent.append(record["event_id"])

    def flush(self, timeout=30.0):
        return self.waiting


@pytest.fixture
def file(tmp_path):
    return CursorFile(tmp_path / "cursor.json", clock=lambda: 1_000_000.0)


def test_a_saved_position_comes_back(file):
    assert file.load() is None
    assert file.save('[{"offset": 7}]', FakeProducer())
    assert CursorFile(file.path, clock=lambda: 1_000_060.0).load() == '[{"offset": 7}]'


def test_nothing_is_saved_until_kafka_has_the_events(file):
    assert not file.save("c1", FakeProducer(waiting=3))
    with pytest.raises(DeliveryError, match="1 events not delivered"):
        file.save("c1", FakeProducer(errors=["broker gone"]))
    assert file.load() is None


def test_a_folder_that_cannot_be_written_does_not_stop_ingest(tmp_path):
    assert not CursorFile(tmp_path / "missing" / "cursor.json").save("c1", FakeProducer())


def test_an_old_or_broken_file_starts_at_the_live_edge(file):
    file.save("c1", FakeProducer())
    assert CursorFile(file.path, clock=lambda: 1_000_001.0 + MAX_AGE_S).load() is None
    for text in ("{", "[]", '{"cursor": "c1"}'):
        file.path.write_text(text)
        assert file.load() is None


def test_a_restarted_ingest_asks_for_the_events_it_missed(tmp_path, monkeypatch, root):
    raw = json.loads((root / "tests/fixtures/stream_sample.txt").read_text().split("data: ")[1].split("\n")[0])
    asked = []

    def stream(url, *, start=None, on_reconnect=None):
        asked.append(start)
        first = 0 if start is None else int(start) + 1
        yield from ((str(n), raw) for n in range(first, 10))

    monkeypatch.setattr(sse, "live_events", stream)
    monkeypatch.setattr(ingest, "RecordProducer", FakeProducer)
    settings = Settings(cursor_file=str(tmp_path / "cursor.json"))
    assert ingest.run("live", settings, max_events=4) == {"produced": 4}
    assert ingest.run("live", settings) == {"produced": 6}
    assert asked == [None, "3"]


# Events as json.loads returns them. Each one used to raise something other than InvalidEvent.
POISON = {
    "meta is text": ({"meta": "x"}, "missing_meta"),
    "type is a list": ({"type": ["edit"]}, "unknown_type"),
    "timestamp is infinite": ({"timestamp": float("inf")}, "mapping_error"),
    "half a surrogate pair": ({"title": "\ud83d"}, "avro_serialization"),
}


@pytest.mark.parametrize("name", POISON)
def test_one_bad_event_does_not_stop_ingest_for_ever(name, tmp_path, monkeypatch, root):
    """With a saved position, an event that stops the service would stop every restart as well."""
    good = json.loads((root / "tests/fixtures/stream_sample.txt").read_text().split("data: ")[1].split("\n")[0])
    change, reason = POISON[name]
    dead = []

    class Producer(FakeProducer):
        def send(self, record, headers=None):
            record["title"].encode()  # what Avro does with a string
            super().send(record)

        def send_dlq(self, payload, why, detail, source, headers=None):
            json.loads(payload)  # the raw event can be read back
            dead.append(why)

    def stream(url, *, start=None, on_reconnect=None):
        yield from [("0", good), ("1", {**good, **change}), ("2", good)]

    monkeypatch.setattr(sse, "live_events", stream)
    monkeypatch.setattr(ingest, "RecordProducer", Producer)
    settings = Settings(cursor_file=str(tmp_path / "cursor.json"))
    assert ingest.run("live", settings) == {"produced": 2, "dlq": 1}
    assert dead == [reason]
