from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from kafka_event_backbone.contract import (
    EVENT_TYPE,
    EVENT_VERSION,
    PRODUCER_NAME,
    Event,
    Line,
    OrderPlaced,
    parse_event,
)


@dataclass(frozen=True)
class PlaceOrder:
    order_id: str
    customer_id: str
    currency: str
    lines: tuple[Line, ...]
    event_id: str | None = None
    occurred_at: str | None = None


Publish = Callable[[dict[str, Any]], None]


class Publisher:
    """orders service: build an OrderPlaced envelope, validate, publish."""

    def __init__(self, publish: Publish, *, producer: str = PRODUCER_NAME) -> None:
        self._publish = publish
        self._producer = producer

    def place(self, command: PlaceOrder) -> Event:
        total = sum(line.quantity * line.unit_cents for line in command.lines)
        event = Event(
            event_id=command.event_id or str(uuid4()),
            event_type=EVENT_TYPE,
            event_version=EVENT_VERSION,
            occurred_at=command.occurred_at or _now(),
            producer=self._producer,
            payload=OrderPlaced(
                order_id=command.order_id,
                customer_id=command.customer_id,
                currency=command.currency,
                total_cents=total,
                lines=command.lines,
            ),
        )
        payload = event.as_dict()
        parse_event(payload)
        self._publish(payload)
        return event


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
