"""Server-Sent Events: a small parser and a resuming client for Wikimedia EventStreams.

EventStreams closes long connections (roughly every 15 minutes) and on errors. The client
reconnects with the `Last-Event-ID` header set to the last event's `id`, a JSON list of
Kafka topic, partition and offset (or timestamp) positions, so the stream resumes where it
stopped. Resuming is at-least-once: events around the cut can arrive twice, which is one
real source of the duplicates the Flink job removes.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

import httpx

from .config import USER_AGENT

log = logging.getLogger(__name__)


@dataclass
class SseEvent:
    event: str
    data: str
    id: str | None


def parse_sse(lines: Iterable[str]) -> Iterator[SseEvent]:
    """Parse text/event-stream lines (without line endings) into events."""
    event_type, data, last_id = "message", [], None
    for line in lines:
        if line == "":
            if data:
                yield SseEvent(event_type, "\n".join(data), last_id)
            event_type, data = "message", []
            continue
        if line.startswith(":"):
            continue  # comment / keep-alive
        name, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if name == "event":
            event_type = value
        elif name == "data":
            data.append(value)
        elif name == "id":
            last_id = value
        # "retry" and unknown fields are ignored
    if data:
        yield SseEvent(event_type, "\n".join(data), last_id)


def live_events(
    url: str,
    *,
    start: str | None = None,
    on_reconnect: Callable[[str], None] | None = None,
    max_backoff_s: float = 30.0,
    timeout_s: float = 60.0,
) -> Iterator[tuple[str | None, dict]]:
    """Yield (cursor, event) from the live stream for ever, resuming after every disconnect.
    `start` is a cursor saved by an earlier process (see cursor.py)."""
    cursor = start
    backoff = 1.0
    headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
    while True:
        request_headers = dict(headers)
        if cursor:
            request_headers["Last-Event-ID"] = cursor
        try:
            with httpx.stream("GET", url, headers=request_headers, timeout=timeout_s) as response:
                response.raise_for_status()
                backoff = 1.0
                for sse in parse_sse(response.iter_lines()):
                    if sse.event != "message":
                        continue
                    try:
                        payload = json.loads(sse.data)
                    except ValueError:  # not JSON, or a number too long for Python to read
                        yield sse.id, {"_unparseable": sse.data}
                        continue
                    cursor = sse.id or cursor
                    yield sse.id, payload
            reason = "closed_by_server"
        except (httpx.HTTPError, OSError) as exc:
            reason = type(exc).__name__
            log.warning("stream error %s, reconnecting in %.0f s", exc, backoff)
        if on_reconnect:
            on_reconnect(reason)
        time.sleep(backoff)
        backoff = min(backoff * 2, max_backoff_s)


def cursor_positions(cursor: str | None) -> list[dict]:
    """Decode an EventStreams cursor for logging; [] if it is not the expected JSON list."""
    if not cursor:
        return []
    try:
        value = json.loads(cursor)
    except json.JSONDecodeError:
        return []
    return value if isinstance(value, list) else []
