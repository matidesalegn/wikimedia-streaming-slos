"""The stream position, on disk, so a restarted ingest container resumes where it stopped.

`sse.live_events` resumes after a dropped connection from a cursor it holds in memory. That is
gone when the process is: without this file a restart starts at "now" and the events of the gap
are never read. No SLO can see it, because completeness compares with the events ingested.

A cursor is saved only after Kafka acknowledged every event before it, so a crash re-reads a few
seconds and never skips any. The Flink job removes the copies if they come back within its
DEDUP_TTL (1 hour); see docs/runbook.md for a longer stop.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from pathlib import Path

log = logging.getLogger(__name__)
SAVE_EVERY_S = 5.0
MAX_AGE_S = 24 * 3600.0  # EventStreams keeps about 7 days; a day is as much as this stack should catch up


class DeliveryError(RuntimeError):
    """Kafka refused events that were already read. Stop, and read them again from the saved cursor."""


class CursorFile:
    def __init__(self, path: Path, clock: Callable[[], float] = time.time) -> None:
        self.path, self.clock = path, clock
        self.saved_at = clock()

    def load(self) -> str | None:
        """The saved cursor, or None when there is none, it is unreadable or it is too old."""
        try:
            row = json.loads(self.path.read_text())
            cursor, age = str(row["cursor"]), self.clock() - float(row["saved_at"])
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, TypeError) as exc:
            log.warning("cannot read %s (%s), starting at the live edge", self.path, exc)
            return None
        if age > MAX_AGE_S:
            log.warning("the saved position is %.1f h old, starting at the live edge: that gap is not ingested",
                        age / 3600)
            return None
        log.info("resuming the stream from %.0f s ago", age)
        return cursor

    def due(self) -> bool:
        return self.clock() - self.saved_at >= SAVE_EVERY_S

    def save(self, cursor: str | None, producer) -> bool:
        """Wait for Kafka, then store the cursor. False when events are still on their way."""
        self.saved_at = self.clock()
        waiting = producer.flush()
        if producer.errors:
            raise DeliveryError(f"{len(producer.errors)} events not delivered, first: {producer.errors[0]}")
        if waiting or not cursor:
            return False
        tmp = self.path.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps({"cursor": cursor, "saved_at": self.clock()}))
            os.replace(tmp, self.path)  # a crash leaves the old file or the new one, never half of one
        except OSError as exc:  # keep ingesting: only a restart would lose events
            log.error("cannot save the stream position: %s", exc)
            return False
        return True
