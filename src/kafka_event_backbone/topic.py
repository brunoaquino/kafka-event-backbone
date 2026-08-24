from __future__ import annotations

from collections.abc import Iterator
from typing import Any


class InMemoryTopic:
    """One topic, in process. Same contract the Kafka adapter uses."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.records: list[dict[str, Any]] = []

    def publish(self, message: dict[str, Any]) -> None:
        self.records.append(message)

    def consume(self) -> Iterator[dict[str, Any]]:
        yield from list(self.records)
