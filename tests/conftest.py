from __future__ import annotations

from typing import Any


def order_placed(
    *,
    event_id: str = "11111111-1111-4111-8111-111111111111",
    order_id: str = "ord-1",
    customer_id: str = "cust-1",
    currency: str = "BRL",
    total_cents: int = 1990,
    sku: str = "SKU-1",
    quantity: int = 2,
    unit_cents: int = 995,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": "OrderPlaced",
        "event_version": 1,
        "occurred_at": "2026-08-24T16:00:00Z",
        "producer": "orders",
        "payload": {
            "order_id": order_id,
            "customer_id": customer_id,
            "currency": currency,
            "total_cents": total_cents,
            "lines": [
                {"sku": sku, "quantity": quantity, "unit_cents": unit_cents},
            ],
        },
    }
