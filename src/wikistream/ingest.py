"""The ingest service: a source (live SSE, synthetic or replay file) into Kafka."""

from __future__ import annotations

import json
import logging
import signal
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from opentelemetry import metrics

from . import events
from .config import SCHEMA_DIR, Settings
from .cursor import CursorFile
from .producer import RecordProducer, SerializationError, raw_bytes
from .registry import load_schema

log = logging.getLogger(__name__)
meter = metrics.get_meter("wikistream.ingest")

_events = meter.create_counter("wikistream.ingest.events", unit="{event}",
                               description="Events read from the source, by outcome")
_lag = meter.create_histogram("wikistream.ingest.event_lag", unit="ms",
                              description="Ingest time minus event time (meta.dt)")
_reconnects = meter.create_counter("wikistream.ingest.reconnects", unit="{reconnect}")
_injected = meter.create_counter("wikistream.ingest.injected_faults", unit="{event}")

_state = {"last_event_ms": 0}


def _observe_last(_options):
    from opentelemetry.metrics import Observation

    if _state["last_event_ms"]:
        yield Observation(_state["last_event_ms"] / 1000.0)


meter.create_observable_gauge("wikistream.ingest.last_event_time", callbacks=[_observe_last], unit="s",
                              description="Event time of the newest event produced, epoch seconds")

Item = tuple[str, str | None, dict[str, Any]]  # (fault tag, cursor, raw event)


def source_items(source: str, settings: Settings, replay_file: str | None = None,
                 start: str | None = None) -> Iterator[Item]:
    if source == "live":
        from .sse import live_events

        def reconnected(reason: str) -> None:
            _reconnects.add(1, {"reason": reason})

        for cursor, raw in live_events(settings.live_url, start=start, on_reconnect=reconnected):
            yield "", cursor, raw
    elif source == "synthetic":
        from .synthetic import synthetic_events

        yield from synthetic_events(settings.synthetic_rate)
    elif source == "replay":
        yield from replay(Path(replay_file or "/data/capture.jsonl"))
    else:
        raise ValueError(f"unknown source {source!r}")


def replay(path: Path, speed: float = 1.0) -> Iterator[Item]:
    """Replay a capture (one {"cursor", "received_at", "event"} JSON per line) at recorded pace."""
    first_rx = None
    start = time.time()
    with path.open() as fh:
        for line in fh:
            row = json.loads(line)
            rx = row.get("received_at", 0.0)
            first_rx = rx if first_rx is None else first_rx
            wait = (rx - first_rx) / speed - (time.time() - start)
            if wait > 0:
                time.sleep(wait)
            yield "", row.get("cursor"), row["event"]


def process(item: Item, producer: RecordProducer, source: str) -> str:
    """Validate and send one item. Returns the outcome label.

    An event that breaks the mapping in a way nobody foresaw goes to the dead letters too. If it
    stopped the service, the restart would read it again from the saved position and stop again.
    """
    fault, cursor, raw = item
    headers = {"source": source}
    if fault:
        headers["wikistream-fault"] = fault
        _injected.add(1, {"fault": fault})
    try:
        if isinstance(raw, dict) and events.is_canary(raw):
            return "canary"
        record = events.to_record(raw, cursor=cursor)
    except events.InvalidEvent as exc:
        producer.send_dlq(raw_bytes(raw), exc.reason, exc.detail, source, headers)
        return "dlq"
    except Exception as exc:  # noqa: BLE001 - the mapping reads nothing but the event, so the event is at fault
        log.exception("an event the mapping cannot handle")
        producer.send_dlq(raw_bytes(raw), "mapping_error", f"{type(exc).__name__}: {exc}", source, headers)
        return "dlq"
    try:
        producer.send(record, headers)
    except (SerializationError, ValueError, TypeError, OverflowError) as exc:
        # Only errors about the values. A registry or broker that is down still stops the service.
        producer.send_dlq(raw_bytes(raw), "avro_serialization", str(exc), source, headers)
        return "dlq"
    _lag.record(record["ingested_at"] - record["event_time"], {"source": source})
    _state["last_event_ms"] = max(_state["last_event_ms"], record["event_time"])
    return "produced"


def run(source: str, settings: Settings | None = None, replay_file: str | None = None,
        max_events: int | None = None) -> dict[str, int]:
    settings = settings or Settings()
    schema = load_schema(SCHEMA_DIR / f"{settings.value_subject}.avsc")
    producer = RecordProducer(settings, schema)
    stop = {"flag": False}

    def _stop(*_):
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    counts: dict[str, int] = {}
    last_log = time.time()
    position = CursorFile(Path(settings.cursor_file)) if source == "live" and settings.cursor_file else None
    cursor = position.load() if position else None
    for n, item in enumerate(source_items(source, settings, replay_file, cursor), start=1):
        outcome = process(item, producer, source)
        counts[outcome] = counts.get(outcome, 0) + 1
        _events.add(1, {"source": source, "outcome": outcome})
        cursor = item[1] or cursor
        if position and position.due():
            position.save(cursor, producer)  # stops the service on a delivery error; Compose restarts it
        if time.time() - last_log >= 60:
            log.info("ingest %s: %s", source, counts)
            last_log = time.time()
        if stop["flag"] or (max_events and n >= max_events):
            break
    if position:
        position.save(cursor, producer)
    producer.flush()
    if producer.errors:
        log.error("%d delivery errors, first: %s", len(producer.errors), producer.errors[0])
    return counts


def capture(path: Path, seconds: float, settings: Settings | None = None) -> int:
    """Record the live stream to a JSONL file for `--source replay` (needs internet access)."""
    from .sse import live_events

    settings = settings or Settings()
    path.parent.mkdir(parents=True, exist_ok=True)
    end = time.time() + seconds
    n = 0
    with path.open("w") as fh:
        for cursor, raw in live_events(settings.live_url):
            fh.write(json.dumps({"cursor": cursor, "received_at": time.time(), "event": raw}) + "\n")
            n += 1
            if time.time() >= end:
                break
    return n
