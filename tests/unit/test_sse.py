import json

from wikistream.sse import cursor_positions, parse_sse


def test_live_wire_format(root):
    lines = (root / "tests/fixtures/stream_sample.txt").read_text().splitlines()
    parsed = list(parse_sse(lines))
    assert len(parsed) == 3  # the ':ok' comment is not an event
    assert all(e.event == "message" for e in parsed)
    assert json.loads(parsed[0].data)["wiki"] == "arwiki"
    assert cursor_positions(parsed[0].id)[1]["topic"] == "codfw.mediawiki.recentchange"


def test_multiline_data_and_no_trailing_blank_line():
    lines = ["event: message", "id: 7", "data: {\"a\":", "data: 1}", "", "data: last"]
    parsed = list(parse_sse(lines))
    assert parsed[0].data == '{"a":\n1}' and parsed[0].id == "7"
    assert parsed[1].data == "last" and parsed[1].id == "7"  # the id carries over, as in the SSE spec


def test_retry_and_unknown_fields_are_ignored():
    assert [e.data for e in parse_sse(["retry: 1000", "foo: bar", "data: x", ""])] == ["x"]


def test_cursor_positions_tolerates_garbage():
    assert cursor_positions(None) == [] and cursor_positions("not json") == [] and cursor_positions("{}") == []
