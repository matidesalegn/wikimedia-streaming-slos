"""An offline source shaped like the live recentchange stream, with injected faults.

It produces the same raw JSON the live stream sends (nested meta, ISO meta.dt, epoch-second
timestamp, length and revision objects), so the ingest service runs the same mapping and
validation code on both. The mix of wikis and change types is a rough shape from watching
the live stream, not a measurement.

Faults are injected on purpose, each tagged so ClickHouse can measure ground truth:
- duplicate: the same event (same meta.id) sent again a few seconds later
- replay: the last N events sent again, the way a resumed SSE connection replays
- out_of_order: sent 5 to 25 s late, inside the job's 30 s watermark bound
- late: sent 45 to 180 s late, behind the watermark, so it must take the late path
- invalid: missing meta.id or a broken meta.dt, so it must go to the dead-letter topic
- canary: a Wikimedia-style monitoring event that ingest must drop
"""

from __future__ import annotations

import heapq
import itertools
import random
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

WIKIS: list[tuple[str, str, float]] = [
    ("wikidatawiki", "www.wikidata.org", 30),
    ("commonswiki", "commons.wikimedia.org", 25),
    ("enwiki", "en.wikipedia.org", 15),
    ("dewiki", "de.wikipedia.org", 3),
    ("frwiki", "fr.wikipedia.org", 3),
    ("eswiki", "es.wikipedia.org", 2.5),
    ("ruwiki", "ru.wikipedia.org", 2),
    ("jawiki", "ja.wikipedia.org", 2),
    ("itwiki", "it.wikipedia.org", 1.5),
    ("arwiki", "ar.wikipedia.org", 1.5),
    ("zhwiki", "zh.wikipedia.org", 1.5),
    ("ptwiki", "pt.wikipedia.org", 1.2),
    ("trwiktionary", "tr.wiktionary.org", 0.8),
    ("enwiktionary", "en.wiktionary.org", 1),
    ("swwiki", "sw.wikipedia.org", 0.3),
    ("amwiki", "am.wikipedia.org", 0.15),
    ("omwiki", "om.wikipedia.org", 0.1),
    ("tiwiki", "ti.wikipedia.org", 0.05),
]
TYPES: list[tuple[str, float]] = [("edit", 55), ("categorize", 25), ("log", 9), ("new", 9), ("external", 2)]


@dataclass(frozen=True)
class FaultRates:
    duplicate: float = 0.005
    out_of_order: float = 0.01
    late: float = 0.001
    invalid: float = 0.0005
    replay_every_s: float = 600.0
    replay_size: int = 50
    canary_every_s: float = 60.0

    @classmethod
    def none(cls) -> FaultRates:
        return cls(0, 0, 0, 0, 0, 0, 0)


def iso_ms(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{epoch_ms % 1000:03d}Z"


class SyntheticStream:
    """Call `due(now)` repeatedly; it returns (fault_tag, cursor, raw_event) ready to send."""

    def __init__(self, rate: float, faults: FaultRates | None = None, seed: int | None = None,
                 start_s: float | None = None) -> None:
        self.rate = rate
        self.faults = faults or FaultRates()
        self.rng = random.Random(seed)
        self._queue: list[tuple[float, int, str, dict[str, Any]]] = []
        self._seq = itertools.count()
        self._recent: deque[dict[str, Any]] = deque(maxlen=max(self.faults.replay_size, 1))
        self._offset = 0
        start = time.time() if start_s is None else start_s
        self._next_arrival = start
        self._next_replay = start + self.faults.replay_every_s if self.faults.replay_every_s else float("inf")
        self._next_canary = start + self.faults.canary_every_s if self.faults.canary_every_s else float("inf")
        self._wiki_names = [w for w, _, _ in WIKIS]
        self._wiki_weights = [x for _, _, x in WIKIS]
        self._servers = {w: s for w, s, _ in WIKIS}
        self._users = [f"Editor{n}" for n in range(4000)] + [f"Bot{n}Bot" for n in range(60)]

    # -- event construction -------------------------------------------------------------
    def _new_event(self, emitted_ms: int) -> dict[str, Any]:
        rng = self.rng
        wiki = rng.choices(self._wiki_names, self._wiki_weights)[0]
        server = self._servers[wiki]
        change_type = rng.choices([t for t, _ in TYPES], [w for _, w in TYPES])[0]
        bot = rng.random() < 0.3
        user = rng.choice(self._users[4000:] if bot else self._users[:4000])
        self._offset += 1
        title = f"Page {rng.randrange(10**6)}"
        event: dict[str, Any] = {
            "$schema": "/mediawiki/recentchange/1.0.0",
            "meta": {
                "uri": f"https://{server}/wiki/{title.replace(' ', '_')}",
                "id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "domain": server,
                "stream": "mediawiki.recentchange",
                "dt": iso_ms(emitted_ms),
                "topic": "synthetic.mediawiki.recentchange",
                "partition": 0,
                "offset": self._offset,
            },
            "type": change_type,
            "namespace": 14 if change_type == "categorize" else rng.choice([0, 0, 0, 1, 2, 4, 6, 10]),
            "title": title,
            # MediaWiki's own timestamp is whole seconds and trails meta.dt by 0 to 3 s.
            "timestamp": int(emitted_ms / 1000 - rng.uniform(0, 3)),
            "user": user,
            "bot": bot,
            "wiki": wiki,
            "server_name": server,
        }
        if change_type in ("edit", "new"):
            new_len = rng.randrange(50, 60000)
            event["minor"] = rng.random() < 0.2
            if change_type == "edit":
                old_len = max(0, new_len + int(rng.gauss(0, 400)))
                event["length"] = {"old": old_len, "new": new_len}
                event["revision"] = {"old": rng.randrange(10**9), "new": rng.randrange(10**9, 2 * 10**9)}
            else:
                event["length"] = {"new": new_len}
                event["revision"] = {"new": rng.randrange(10**9, 2 * 10**9)}
        if change_type == "log":
            event["log_type"] = rng.choice(["delete", "move", "block", "upload", "patrol"])
        return event

    def _cursor(self, event: dict[str, Any]) -> str:
        offset = event.get("meta", {}).get("offset", 0)
        return f'[{{"topic":"synthetic.mediawiki.recentchange","partition":0,"offset":{offset}}}]'

    def _push(self, at: float, tag: str, event: dict[str, Any]) -> None:
        heapq.heappush(self._queue, (at, next(self._seq), tag, event))

    # -- scheduling ---------------------------------------------------------------------
    def _arrivals(self, now: float) -> None:
        rng, f = self.rng, self.faults
        while self._next_arrival <= now:
            t = self._next_arrival
            emitted_ms = int(t * 1000 - rng.uniform(0, 50))
            event = self._new_event(emitted_ms)
            roll = rng.random()
            if roll < f.invalid:
                broken = dict(event, meta=dict(event["meta"]))
                if rng.random() < 0.5:
                    broken["meta"].pop("id")
                else:
                    broken["meta"]["dt"] = "not-a-date"
                self._push(t, "invalid", broken)
            elif roll < f.invalid + f.late:
                self._push(t + rng.uniform(45, 180), "late", event)
            elif roll < f.invalid + f.late + f.out_of_order:
                self._push(t + rng.uniform(5, 25), "out_of_order", event)
            else:
                self._push(t, "", event)
            if roll >= f.invalid:
                self._recent.append(event)
                if rng.random() < f.duplicate:
                    self._push(t + rng.uniform(0.5, 10), "duplicate", event)
            self._next_arrival += rng.expovariate(self.rate) if self.rate > 0 else float("inf")
        if now >= self._next_replay:
            for event in list(self._recent):
                self._push(now, "replay", event)
            self._next_replay += f.replay_every_s
        if now >= self._next_canary:
            canary = self._new_event(int(now * 1000))
            canary["meta"]["domain"] = "canary"
            self._push(now, "canary", canary)
            self._next_canary += f.canary_every_s

    def due(self, now: float) -> list[tuple[str, str, dict[str, Any]]]:
        self._arrivals(now)
        out = []
        while self._queue and self._queue[0][0] <= now:
            _, _, tag, event = heapq.heappop(self._queue)
            out.append((tag, self._cursor(event), event))
        return out


def synthetic_events(
    rate: float,
    faults: FaultRates | None = None,
    seed: int | None = None,
    tick_s: float = 0.05,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[tuple[str, str, dict[str, Any]]]:
    stream = SyntheticStream(rate, faults, seed, start_s=clock())
    while True:
        yield from stream.due(clock())
        sleep(tick_s)
