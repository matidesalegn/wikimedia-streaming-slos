"""Kafka producer: Avro values through the Schema Registry, a dead-letter topic for the rest.

- Idempotent producer (acks=all, enable.idempotence): a broker retry never writes a copy.
- auto.register.schemas is off: the producer may only write a schema already registered
  under the subject, so the registry, not the producer, decides what reaches the topic.
- The key is the event id, so copies of one event land in the same partition.
- Records carry W3C trace context in their headers when the event is traced, and a
  `wikistream-fault` header when the synthetic source injected a fault (ground truth for
  the completeness checks).
"""

from __future__ import annotations

import json
import time
from typing import Any

from confluent_kafka import KafkaError, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError
from opentelemetry import metrics, trace
from opentelemetry.propagate import inject

from .config import Settings

meter = metrics.get_meter("wikistream.producer")
tracer = trace.get_tracer("wikistream.producer")

_delivered = meter.create_counter("wikistream.producer.delivered", unit="{record}",
                                  description="Records acknowledged by Kafka, by topic")
_failed = meter.create_counter("wikistream.producer.delivery_failed", unit="{record}")
_latency = meter.create_histogram("wikistream.producer.delivery_latency", unit="ms",
                                  description="produce() call to broker acknowledgement")


class RecordProducer:
    def __init__(self, settings: Settings, schema_str: str, extra_conf: dict[str, Any] | None = None) -> None:
        self.settings = settings
        registry = SchemaRegistryClient({"url": settings.schema_registry_url})
        self.serializer = AvroSerializer(
            registry,
            schema_str,
            conf={"auto.register.schemas": False, "use.latest.version": False, "normalize.schemas": True},
        )
        conf = {
            "bootstrap.servers": settings.kafka_bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 50,
            "compression.type": "zstd",
            "client.id": "wikistream-ingest",
        }
        conf.update(extra_conf or {})
        self.producer = Producer(conf)
        self.errors: list[str] = []

    def _on_delivery(self, started: float):
        def callback(err: KafkaError | None, msg) -> None:
            topic = msg.topic() if msg is not None else "unknown"
            if err is not None:
                _failed.add(1, {"topic": topic})
                self.errors.append(str(err))
                return
            _delivered.add(1, {"topic": topic})
            _latency.record((time.monotonic() - started) * 1000, {"topic": topic})
        return callback

    def send(self, record: dict[str, Any], headers: dict[str, str] | None = None) -> None:
        topic = self.settings.topics.source
        with tracer.start_as_current_span("wikistream.produce", kind=trace.SpanKind.PRODUCER) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", topic)
            span.set_attribute("messaging.message.id", record["event_id"])
            span.set_attribute("wiki", record["wiki"])
            with tracer.start_as_current_span("avro.serialize"):
                value = self.serializer(record, SerializationContext(topic, MessageField.VALUE))
            carrier: dict[str, str] = dict(headers or {})
            if span.get_span_context().trace_flags.sampled:
                inject(carrier)
            self._produce(topic, record["event_id"].encode(), value, carrier)

    def send_dlq(self, payload: bytes, reason: str, detail: str, source: str,
                 headers: dict[str, str] | None = None) -> None:
        detail = detail[:500].encode("utf-8", "backslashreplace").decode()
        carrier = {"error.reason": reason, "error.detail": detail, "source": source}
        carrier.update(headers or {})
        self._produce(self.settings.topics.dlq, None, payload, carrier)

    def _produce(self, topic: str, key: bytes | None, value: bytes, headers: dict[str, str]) -> None:
        started = time.monotonic()
        while True:
            try:
                self.producer.produce(topic, value=value, key=key, headers=list(headers.items()),
                                      on_delivery=self._on_delivery(started))
                break
            except BufferError:
                self.producer.poll(0.5)  # local queue full: wait for deliveries, then retry
        self.producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self.producer.flush(timeout)


def raw_bytes(raw: Any) -> bytes:
    """The event for the dead letters. Half a surrogate pair has no UTF-8 form, so it stays escaped."""
    text = str(raw["_unparseable"]) if isinstance(raw, dict) and "_unparseable" in raw \
        else json.dumps(raw, ensure_ascii=False)
    return text.encode("utf-8", "backslashreplace")


__all__ = ["RecordProducer", "SerializationError", "raw_bytes"]
