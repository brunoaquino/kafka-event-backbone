from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

from kafka_event_backbone.contract import TOPIC

OnMessage = Callable[[dict[str, Any]], None]


def build_producer(bootstrap: str) -> KafkaProducer:
    # enable_idempotence stops the producer from writing the same record
    # twice on a retry. It does not stop the consumer from seeing the same
    # event_id after a rebalance. That is a different problem.
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        enable_idempotence=True,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
    )


def publish(producer: KafkaProducer, message: dict[str, Any], topic: str = TOPIC) -> None:
    producer.send(topic, key=message["event_id"], value=message)
    producer.flush()


def consume_forever(
    bootstrap: str,
    on_message: OnMessage,
    *,
    topic: str = TOPIC,
    group_id: str = "fulfillment",
) -> None:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    try:
        for record in consumer:
            on_message(record.value)
            consumer.commit()
    finally:
        consumer.close()
