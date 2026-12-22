"""One-shot set-up: Kafka topics, the schema contract, ClickHouse tables. Safe to re-run."""

from __future__ import annotations

import logging

from confluent_kafka.admin import AdminClient, NewTopic

from . import db
from .config import CLICKHOUSE_SQL_DIR, SCHEMA_DIR, Settings
from .registry import IncompatibleSchemaError, Registry, load_schema, subject_for

log = logging.getLogger(__name__)

DAY_MS = 24 * 3600 * 1000


def topic_specs(settings: Settings) -> list[NewTopic]:
    t = settings.topics
    return [
        NewTopic(t.source, 3, 1, config={"retention.ms": str(DAY_MS), "compression.type": "producer"}),
        NewTopic(t.dlq, 1, 1, config={"retention.ms": str(7 * DAY_MS)}),
        NewTopic(t.late, 1, 1, config={"retention.ms": str(7 * DAY_MS)}),
        # Compacted: the latest value per (window_start, wiki) key is the answer.
        NewTopic(t.windows, 3, 1, config={"cleanup.policy": "compact,delete",
                                          "retention.ms": str(7 * DAY_MS)}),
    ]


def create_topics(settings: Settings) -> list[str]:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    existing = set(admin.list_topics(timeout=30).topics)
    wanted = [spec for spec in topic_specs(settings) if spec.topic not in existing]
    created = []
    for topic, future in (admin.create_topics(wanted) if wanted else {}).items():
        future.result()
        created.append(topic)
    return created


def register_contracts(settings: Settings) -> dict[str, int]:
    registry = Registry(settings.schema_registry_url)
    registry.wait_ready()
    ids = {}
    for path in sorted(SCHEMA_DIR.glob("*.avsc")):
        subject = subject_for(path)
        registry.set_compatibility(subject, "BACKWARD")
        try:
            ids[subject] = registry.register(subject, load_schema(path))
        except IncompatibleSchemaError:
            log.error("schemas/%s is not BACKWARD compatible with the registered version", path.name)
            raise
    return ids


def run(settings: Settings | None = None, clickhouse: bool = True) -> dict:
    settings = settings or Settings()
    created = create_topics(settings)
    ids = register_contracts(settings)
    n = 0
    if clickhouse:
        n = db.apply_dir(db.client(settings), CLICKHOUSE_SQL_DIR, db.ddl_values(settings))
    result = {"topics_created": created, "schema_ids": ids, "clickhouse_statements": n}
    log.info("init: %s", result)
    return result
