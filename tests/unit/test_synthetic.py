from collections import Counter

from wikistream import events
from wikistream.synthetic import FaultRates, SyntheticStream


def drain(stream: SyntheticStream, seconds: float, start: float = 0.0, step: float = 0.1):
    out, t = [], start
    while t <= start + seconds:
        out.extend((t, *item) for item in stream.due(t))
        t += step
    return out


def test_clean_stream_is_valid_and_near_the_rate():
    items = drain(SyntheticStream(rate=40, faults=FaultRates.none(), seed=1, start_s=0.0), 60)
    assert {tag for _, tag, _, _ in items} == {""}
    assert 2000 < len(items) < 2800  # Poisson around 2,400
    for _, _, cursor, raw in items:
        record = events.to_record(raw, cursor=cursor, now_ms=0)
        assert record["wiki"] and record["event_id"]


def test_same_seed_same_stream():
    a = drain(SyntheticStream(rate=10, seed=7, start_s=0.0), 30)
    b = drain(SyntheticStream(rate=10, seed=7, start_s=0.0), 30)
    assert [r["meta"]["id"] for *_, r in a] == [r["meta"]["id"] for *_, r in b]


def test_faults_behave_as_labelled():
    faults = FaultRates(duplicate=0.05, out_of_order=0.05, late=0.02, invalid=0.02,
                        replay_every_s=120, replay_size=20, canary_every_s=60)
    stream = SyntheticStream(rate=20, faults=faults, seed=3, start_s=0.0)
    items = drain(stream, 400)
    tags = Counter(tag for _, tag, _, _ in items)
    assert all(tags[k] > 0 for k in ("duplicate", "out_of_order", "late", "invalid", "replay", "canary"))

    for sent_at, tag, _, raw in items:
        if tag in ("late", "out_of_order"):
            delay = sent_at - events.parse_iso_ms(raw["meta"]["dt"]) / 1000
            assert (45 <= delay <= 181) if tag == "late" else (5 <= delay <= 26)
        if tag == "invalid":
            try:
                events.to_record(raw)
                raise AssertionError("invalid event passed validation")
            except events.InvalidEvent:
                pass
        if tag == "canary":
            assert events.is_canary(raw)

    first_ids = {raw["meta"]["id"] for _, tag, _, raw in items if tag in ("", "out_of_order", "late")}
    first_ids |= {raw["meta"]["id"] for *_, tag, raw in stream._queue if tag in ("out_of_order", "late")}
    copies = [raw["meta"]["id"] for _, tag, _, raw in items if tag in ("duplicate", "replay")]
    assert copies and all(i in first_ids for i in copies)  # copies always repeat a real event id
