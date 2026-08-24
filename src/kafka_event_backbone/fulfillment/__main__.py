from __future__ import annotations

import argparse
import os
import sys
from typing import Any

from kafka_event_backbone.contract import SchemaError, TOPIC
from kafka_event_backbone.fulfillment.ledger import Ledger
from kafka_event_backbone.handler import IdempotentHandler, Outcome
from kafka_event_backbone.inbox import InMemoryInbox
from kafka_event_backbone.kafka_io import consume_forever

DEFAULT_BOOTSTRAP = "localhost:19092"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Consume orders.order-placed.v1 with an idempotent inbox.",
    )
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", TOPIC))
    parser.add_argument("--group", default=os.environ.get("KAFKA_GROUP", "fulfillment"))
    args = parser.parse_args(argv)

    ledger = Ledger()
    handler = IdempotentHandler(InMemoryInbox(), ledger.record)

    def on_message(raw: dict[str, Any]) -> None:
        try:
            outcome = handler.handle(raw)
        except SchemaError as exc:
            # Do not swallow. A poison pill parks the partition until the
            # producer is fixed. Silent skip is how bad events become "data".
            print(f"schema-error: {exc}", file=sys.stderr)
            raise
        match outcome:
            case Outcome.APPLIED:
                last = ledger.rows[-1]
                print(
                    f"applied event_id={last.event_id} order_id={last.order_id} "
                    f"ledger={len(ledger.rows)}"
                )
            case Outcome.DUPLICATE:
                print(f"duplicate event_id={raw.get('event_id')} skipped")
            case _:
                raise RuntimeError(f"unhandled outcome: {outcome}")

    print(f"consuming topic={args.topic} group={args.group} bootstrap={args.bootstrap}")
    consume_forever(args.bootstrap, on_message, topic=args.topic, group_id=args.group)
    return 0


if __name__ == "__main__":
    sys.exit(main())
