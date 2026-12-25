"""Settings from the environment, with defaults that match docker-compose.yml."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_DIR = Path(os.environ.get("WIKISTREAM_SCHEMA_DIR", PROJECT_ROOT / "schemas"))
CLICKHOUSE_SQL_DIR = Path(os.environ.get("WIKISTREAM_CLICKHOUSE_DIR", PROJECT_ROOT / "clickhouse" / "init"))

LIVE_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia asks API clients to identify themselves with a descriptive User-Agent.
USER_AGENT = "wikistream-slo-demo/0.1 (open-source portfolio project; +https://github.com/matidesalegn)"


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Topics:
    source: str = "wiki.recentchange"
    dlq: str = "wiki.recentchange.dlq"
    late: str = "wiki.recentchange.late"
    windows: str = "wiki.edits_per_minute"


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:29092"))
    schema_registry_url: str = field(default_factory=lambda: _env("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
    clickhouse_host: str = field(default_factory=lambda: _env("CLICKHOUSE_HOST", "localhost"))
    clickhouse_port: int = field(default_factory=lambda: int(_env("CLICKHOUSE_PORT", "8123")))
    clickhouse_user: str = field(default_factory=lambda: _env("CLICKHOUSE_USER", "wiki"))
    clickhouse_password: str = field(default_factory=lambda: _env("CLICKHOUSE_PASSWORD", "wiki"))
    prometheus_url: str = field(default_factory=lambda: _env("PROMETHEUS_URL", "http://localhost:9090"))
    alertmanager_url: str = field(default_factory=lambda: _env("ALERTMANAGER_URL", "http://localhost:9093"))
    flink_rest_url: str = field(default_factory=lambda: _env("FLINK_REST_URL", "http://localhost:8088"))
    live_url: str = field(default_factory=lambda: _env("WIKIMEDIA_STREAM_URL", LIVE_URL))
    # Empty: do not keep the live stream position between runs.
    cursor_file: str = field(default_factory=lambda: _env("INGEST_CURSOR_FILE", ""))
    synthetic_rate: float = field(default_factory=lambda: float(_env("SYNTHETIC_RATE", "40")))
    topics: Topics = field(default_factory=Topics)

    @property
    def value_subject(self) -> str:
        return f"{self.topics.source}-value"
