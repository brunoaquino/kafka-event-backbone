from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker, ValidationError

TOPIC = "orders.order-placed.v1"
EVENT_TYPE = "OrderPlaced"
EVENT_VERSION = 1
PRODUCER_NAME = "orders"

_REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = _REPO_ROOT / "schema" / "order-placed.v1.json"


class SchemaError(ValueError):
    """The payload is not a valid OrderPlaced v1 event."""


def load_schema() -> dict[str, Any]:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


_VALIDATOR = Draft202012Validator(load_schema(), format_checker=FormatChecker())


@dataclass(frozen=True)
class Line:
    sku: str
    quantity: int
    unit_cents: int


@dataclass(frozen=True)
class OrderPlaced:
    order_id: str
    customer_id: str
    currency: str
    total_cents: int
    lines: tuple[Line, ...]


@dataclass(frozen=True)
class Event:
    event_id: str
    event_type: str
    event_version: int
    occurred_at: str
    producer: str
    payload: OrderPlaced

    def as_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "event_version": self.event_version,
            "occurred_at": self.occurred_at,
            "producer": self.producer,
            "payload": {
                "order_id": self.payload.order_id,
                "customer_id": self.payload.customer_id,
                "currency": self.payload.currency,
                "total_cents": self.payload.total_cents,
                "lines": [
                    {
                        "sku": line.sku,
                        "quantity": line.quantity,
                        "unit_cents": line.unit_cents,
                    }
                    for line in self.payload.lines
                ],
            },
        }


def validate_payload(raw: object) -> dict[str, Any]:
    try:
        _VALIDATOR.validate(raw)
    except ValidationError as exc:
        raise SchemaError(exc.message) from exc
    if not isinstance(raw, dict):
        raise SchemaError("event must be an object")
    return raw


def parse_event(raw: object) -> Event:
    payload = validate_payload(raw)
    body = payload["payload"]
    return Event(
        event_id=payload["event_id"],
        event_type=payload["event_type"],
        event_version=payload["event_version"],
        occurred_at=payload["occurred_at"],
        producer=payload["producer"],
        payload=OrderPlaced(
            order_id=body["order_id"],
            customer_id=body["customer_id"],
            currency=body["currency"],
            total_cents=body["total_cents"],
            lines=tuple(
                Line(
                    sku=item["sku"],
                    quantity=item["quantity"],
                    unit_cents=item["unit_cents"],
                )
                for item in body["lines"]
            ),
        ),
    )
