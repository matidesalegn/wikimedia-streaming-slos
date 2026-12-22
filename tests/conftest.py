import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def live_sample() -> list[dict]:
    """Six real recentchange events (21 Dec 2026), one per change type plus a bot edit."""
    return [json.loads(line) for line in (FIXTURES / "recentchange_sample.jsonl").read_text().splitlines()]


@pytest.fixture
def root() -> Path:
    return ROOT
