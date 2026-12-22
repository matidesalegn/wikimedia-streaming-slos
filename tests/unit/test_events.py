import io
import json

import fastavro
import pytest

from wikistream import events
from wikistream.config import SCHEMA_DIR


@pytest.fixture(scope="module")
def schema():
    return fastavro.parse_schema(json.loads((SCHEMA_DIR / "wiki.recentchange-value.avsc").read_text()))


def test_every_live_event_maps_and_matches_the_contract(live_sample, schema):
    for row in live_sample:
        record = events.to_record(row["event"], cursor=row["cursor"], now_ms=1_797_883_391_000)
        assert fastavro.validate(record, schema)
        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, schema, record)  # round-trips through Avro
        buf.seek(0)
        assert fastavro.schemaless_reader(buf, schema)["event_id"] == row["event"]["meta"]["id"]


def test_edit_fields(live_sample):
    edit = next(r["event"] for r in live_sample if r["event"]["wiki"] == "enwiki")
    rec = events.to_record(edit, now_ms=0)
    assert rec["event_time"] == 1_797_883_390_663  # meta.dt 2026-12-21T20:03:10.663Z
    assert rec["rc_timestamp"] == 1_797_883_388_000  # 'timestamp' is whole seconds and trails meta.dt
    assert (rec["length_old"], rec["length_new"], rec["revision_new"]) == (17498, 17612, 1392731084)
    assert rec["change_type"] == "edit" and rec["bot"] is False


def test_new_page_has_no_old_length(live_sample):
    new = next(r["event"] for r in live_sample if r["event"]["type"] == "new")
    rec = events.to_record(new, now_ms=0)
    assert rec["length_old"] is None and rec["length_new"] == 93


def test_categorize_and_log_have_no_lengths(live_sample):
    for row in live_sample:
        if row["event"]["type"] in ("categorize", "log"):
            rec = events.to_record(row["event"], now_ms=0)
            assert rec["length_old"] is None and rec["revision_new"] is None


@pytest.mark.parametrize(("mutate", "reason"), [
    (lambda e: e["meta"].pop("id"), "missing_event_id"),
    (lambda e: e["meta"].update(dt="yesterday"), "bad_event_time"),
    (lambda e: e["meta"].update(dt="2026-12-21T20:03:10"), "bad_event_time"),  # no time zone
    (lambda e: e.update(type="pagetriage"), "unknown_type"),
    (lambda e: e.update(namespace=True), "bad_type"),
    (lambda e: e.pop("wiki"), "missing_wiki"),
    (lambda e: e.update(length={"old": "12", "new": 30}), "bad_type"),
    (lambda e: e.pop("meta"), "missing_meta"),
])
def test_invalid_events_get_a_reason(live_sample, mutate, reason):
    event = json.loads(json.dumps(live_sample[2]["event"]))
    mutate(event)
    with pytest.raises(events.InvalidEvent) as info:
        events.to_record(event)
    assert info.value.reason == reason


def test_not_an_object():
    with pytest.raises(events.InvalidEvent) as info:
        events.to_record(["a list"])
    assert info.value.reason == "not_an_object"


def test_canary_is_recognised(live_sample):
    event = json.loads(json.dumps(live_sample[0]["event"]))
    assert not events.is_canary(event)
    event["meta"]["domain"] = "canary"
    assert events.is_canary(event)


def test_parse_iso_ms_offsets():
    assert events.parse_iso_ms("1970-01-01T00:00:01.250Z") == 1250
    assert events.parse_iso_ms("1970-01-01T03:00:01+03:00") == 1000
