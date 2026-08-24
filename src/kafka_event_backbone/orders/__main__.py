from __future__ import annotations

import argparse
import os
import sys

from kafka_event_backbone.contract import Line, TOPIC
from kafka_event_backbone.kafka_io import build_producer, publish
from kafka_event_backbone.orders.publisher import PlaceOrder, Publisher

DEFAULT_BOOTSTRAP = "localhost:19092"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Publish one OrderPlaced event to orders.order-placed.v1.",
    )
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", TOPIC))
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--customer-id", required=True)
    parser.add_argument("--currency", default="BRL")
    parser.add_argument("--sku", required=True)
    parser.add_argument("--quantity", type=int, default=1)
    parser.add_argument("--unit-cents", type=int, required=True)
    parser.add_argument(
        "--event-id",
        default=None,
        help="Set this to replay the same envelope and prove consumer idempotency.",
    )
    args = parser.parse_args(argv)

    producer = build_producer(args.bootstrap)
    publisher = Publisher(lambda message: publish(producer, message, topic=args.topic))
    event = publisher.place(
        PlaceOrder(
            order_id=args.order_id,
            customer_id=args.customer_id,
            currency=args.currency,
            lines=(Line(sku=args.sku, quantity=args.quantity, unit_cents=args.unit_cents),),
            event_id=args.event_id,
        )
    )
    producer.close()
    print(f"published event_id={event.event_id} order_id={event.payload.order_id} topic={args.topic}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
