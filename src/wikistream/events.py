"""Map one Wikimedia EventStreams 'recentchange' JSON event onto the Avro contract.

The upstream event (JSON schema /mediawiki/recentchange/1.0.0) is nested and loosely typed:
`meta.dt` is an ISO string, `timestamp` is whole epoch seconds, `length` and `revision`
are objects whose `old` member is missing for new pages. This module flattens it, checks
the fields the pipeline depends on, and raises `InvalidEvent` with a short reason code
for anything that must go to the dead-letter topic instead of the main topic.
"""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any

KNOWN_TYPES = {"edit", "new", "log", "categorize", "external"}
# EventStreams publishes heartbeat "canary" events so Wikimedia can monitor the stream.
CANARY_DOMAIN = "canary"


class InvalidEvent(ValueError):  # noqa: N818 - an event, not an error type, is what is invalid
    """An event that cannot be published on the main topic."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


def is_canary(raw: dict[str, Any]) -> bool:
    meta = raw.get("meta")
    return isinstance(meta, dict) and meta.get("domain") == CANARY_DOMAIN


def parse_iso_ms(value: str) -> int:
    """'2026-12-21T20:03:10.580Z' -> epoch milliseconds."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError("timestamp without a time zone")
    return int(round(parsed.timestamp() * 1000))


def _opt_int(obj: Any, key: str) -> int | None:
    if not isinstance(obj, dict):
        return None
    value = obj.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidEvent("bad_type", f"{key} is not an integer")
    return value


def to_record(raw: dict[str, Any], *, cursor: str | None = None, now_ms: int | None = None) -> dict[str, Any]:
    """Flatten and validate. Returns a dict that matches schemas/wiki.recentchange-value.avsc."""
    if not isinstance(raw, dict):
        raise InvalidEvent("not_an_object")
    meta = raw.get("meta")
    if not isinstance(meta, dict):
        raise InvalidEvent("missing_meta")
    event_id = meta.get("id")
    if not isinstance(event_id, str) or not event_id:
        raise InvalidEvent("missing_event_id")
    dt = meta.get("dt")
    if not isinstance(dt, str):
        raise InvalidEvent("missing_event_time")
    try:
        event_time = parse_iso_ms(dt)
    except ValueError as exc:
        raise InvalidEvent("bad_event_time", str(exc)) from exc

    wiki = raw.get("wiki")
    if not isinstance(wiki, str) or not wiki:
        raise InvalidEvent("missing_wiki")
    change_type = raw.get("type")
    if not isinstance(change_type, str) or change_type not in KNOWN_TYPES:
        raise InvalidEvent("unknown_type", str(change_type))
    namespace = raw.get("namespace")
    if isinstance(namespace, bool) or not isinstance(namespace, int):
        raise InvalidEvent("bad_type", "namespace is not an integer")
    title = raw.get("title")
    if not isinstance(title, str):
        raise InvalidEvent("missing_title")

    rc_ts = raw.get("timestamp")
    if isinstance(rc_ts, bool) or not isinstance(rc_ts, int | float):
        rc_ts_ms = event_time
    else:
        rc_ts_ms = int(rc_ts * 1000)

    length = raw.get("length")
    revision = raw.get("revision")
    user = raw.get("user")
    minor = raw.get("minor")
    return {
        "event_id": event_id,
        "event_time": event_time,
        "rc_timestamp": rc_ts_ms,
        "wiki": wiki,
        "server_name": str(raw.get("server_name") or meta.get("domain") or ""),
        "change_type": change_type,
        "page_namespace": namespace,
        "title": title,
        "user_name": user if isinstance(user, str) else None,
        "bot": bool(raw.get("bot", False)),
        "minor": minor if isinstance(minor, bool) else None,
        "length_old": _opt_int(length, "old"),
        "length_new": _opt_int(length, "new"),
        "revision_new": _opt_int(revision, "new"),
        "ingested_at": now_ms if now_ms is not None else int(time.time() * 1000),
        "source_cursor": cursor,
    }
