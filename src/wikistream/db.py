"""ClickHouse access over HTTP (clickhouse-connect)."""

from __future__ import annotations

import os
import re
import time
from pathlib import Path

import clickhouse_connect

from .config import Settings


def client(settings: Settings | None = None, attempts: int = 30):
    settings = settings or Settings()
    last: Exception | None = None
    for _ in range(attempts):
        try:
            return clickhouse_connect.get_client(
                host=settings.clickhouse_host, port=settings.clickhouse_port,
                username=settings.clickhouse_user, password=settings.clickhouse_password,
                connect_timeout=5, send_receive_timeout=60,
            )
        except Exception as exc:  # noqa: BLE001 - retried, then re-raised
            last = exc
            time.sleep(2)
    raise RuntimeError(f"ClickHouse not reachable: {last}")


def render(sql: str, values: dict[str, str]) -> str:
    def sub(match: re.Match) -> str:
        name = match.group(1)
        if name not in values:
            raise KeyError(f"no value for ${{{name}}}")
        return values[name]

    return re.sub(r"\$\{([A-Z_]+)\}", sub, sql)


def statements(sql: str) -> list[str]:
    """Split a file on ';' at line ends, dropping comment-only chunks."""
    out = []
    for chunk in re.split(r";\s*\n", sql):
        body = "\n".join(line for line in chunk.splitlines() if not line.strip().startswith("--")).strip()
        if body:
            out.append(body.rstrip(";"))
    return out


def apply_dir(ch, directory: Path, values: dict[str, str]) -> int:
    n = 0
    for path in sorted(directory.glob("*.sql")):
        for stmt in statements(render(path.read_text(), values)):
            ch.command(stmt)
            n += 1
    return n


def ddl_values(settings: Settings) -> dict[str, str]:
    return {
        "KAFKA_BOOTSTRAP": os.environ.get("CLICKHOUSE_KAFKA_BOOTSTRAP", settings.kafka_bootstrap),
        "SCHEMA_REGISTRY_URL": os.environ.get("CLICKHOUSE_SCHEMA_REGISTRY_URL", settings.schema_registry_url),
    }
