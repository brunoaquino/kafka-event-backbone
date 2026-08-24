from __future__ import annotations

from kafka_event_backbone.contract import TOPIC, Line
from kafka_event_backbone.fulfillment.ledger import Ledger
from kafka_event_backbone.handler import IdempotentHandler, Outcome
from kafka_event_backbone.inbox import InMemoryInbox
from kafka_event_backbone.orders.publisher import PlaceOrder, Publisher
from kafka_event_backbone.topic import InMemoryTopic


def test_two_services_one_topic_duplicate_delivery_is_a_noop() -> None:
    topic = InMemoryTopic(TOPIC)
    orders = Publisher(topic.publish)
    ledger = Ledger()
    fulfillment = IdempotentHandler(InMemoryInbox(), ledger.record)

    event_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    command = PlaceOrder(
        order_id="ord-100",
        customer_id="cust-9",
        currency="BRL",
        lines=(Line(sku="SKU-42", quantity=1, unit_cents=2500),),
        event_id=event_id,
        occurred_at="2026-08-24T16:30:00Z",
    )

    orders.place(command)
    orders.place(command)

    outcomes = [fulfillment.handle(record) for record in topic.consume()]

    assert topic.name == "orders.order-placed.v1"
    assert len(topic.records) == 2
    assert topic.records[0]["event_id"] == topic.records[1]["event_id"] == event_id
    assert outcomes == [Outcome.APPLIED, Outcome.DUPLICATE]
    assert [row.order_id for row in ledger.rows] == ["ord-100"]
    assert ledger.rows[0].total_cents == 2500


def test_producer_computes_total_from_lines() -> None:
    topic = InMemoryTopic(TOPIC)
    orders = Publisher(topic.publish)

    orders.place(
        PlaceOrder(
            order_id="ord-2",
            customer_id="cust-2",
            currency="USD",
            lines=(
                Line(sku="A", quantity=2, unit_cents=100),
                Line(sku="B", quantity=1, unit_cents=50),
            ),
            event_id="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            occurred_at="2026-08-24T16:31:00Z",
        )
    )

    assert topic.records[0]["payload"]["total_cents"] == 250
