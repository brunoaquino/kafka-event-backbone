from __future__ import annotations

from dataclasses import dataclass

from kafka_event_backbone.contract import Event


@dataclass(frozen=True)
class Fulfillment:
    event_id: str
    order_id: str
    customer_id: str
    total_cents: int
    currency: str


class Ledger:
    """Side effect of the fulfillment service. One row per applied event."""

    def __init__(self) -> None:
        self.rows: list[Fulfillment] = []

    def record(self, event: Event) -> None:
        self.rows.append(
            Fulfillment(
                event_id=event.event_id,
                order_id=event.payload.order_id,
                customer_id=event.payload.customer_id,
                total_cents=event.payload.total_cents,
                currency=event.payload.currency,
            )
        )

    def by_order(self, order_id: str) -> list[Fulfillment]:
        return [row for row in self.rows if row.order_id == order_id]
