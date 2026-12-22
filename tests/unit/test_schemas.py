"""Offline schema evolution checks (the registry-backed gate runs in CI and `make compat`)."""

import io
import json

import fastavro
import pytest
from fastavro.read import SchemaResolutionError

from wikistream import events
from wikistream.config import SCHEMA_DIR


def load(name):
    return fastavro.parse_schema(json.loads((SCHEMA_DIR / name).read_text()))


def written_by_v1(live_sample):
    v1 = load("wiki.recentchange-value.avsc")
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, v1, events.to_record(live_sample[1]["event"], now_ms=0))
    return v1, buf.getvalue()


def test_v2_reads_v1_records(live_sample):
    v1, data = written_by_v1(live_sample)
    record = fastavro.schemaless_reader(io.BytesIO(data), v1, load("evolution/v2-add-optional-field.avsc"))
    assert record["log_type"] is None  # the new optional field takes its default


def test_v3_cannot_read_v1_records(live_sample):
    v1, data = written_by_v1(live_sample)
    with pytest.raises(SchemaResolutionError):
        fastavro.schemaless_reader(io.BytesIO(data), v1, load("evolution/v3-breaking-rename.avsc"))


def test_every_schema_file_parses():
    files = list(SCHEMA_DIR.rglob("*.avsc"))
    assert len(files) == 3
    for path in files:
        fastavro.parse_schema(json.loads(path.read_text()))
